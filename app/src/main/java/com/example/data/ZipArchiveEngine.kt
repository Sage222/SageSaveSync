package com.example.data

import android.content.Context
import android.util.Log
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import java.io.BufferedInputStream
import java.io.BufferedOutputStream
import java.io.File
import java.io.FileInputStream
import java.io.FileOutputStream
import java.io.IOException
import java.security.MessageDigest
import java.util.zip.Deflater
import java.util.zip.ZipEntry
import java.util.zip.ZipFile
import java.util.zip.ZipInputStream
import java.util.zip.ZipOutputStream

data class FolderSnapshot(
    val fingerprint: String,
    val fileCount: Long,
    val directoryCount: Long,
    val totalBytes: Long,
    val newestModifiedEpochMs: Long
) {
    val totalItemCount: Long get() = fileCount + directoryCount
    val isEmpty: Boolean get() = fileCount == 0L && directoryCount == 0L
}

data class LocalSyncBaseline(
    val pairId: String,
    val lastSyncedVersion: Long = 0L,
    val lastSyncedLocalFingerprint: String = "",
    val lastSyncedCloudFingerprint: String = "",
    val lastSyncedEpochMs: Long = 0L
)

data class ZipBuildResult(
    val zipFile: File,
    val compressedSizeBytes: Long,
    val entriesWritten: Int,
    val sourceBytesProcessed: Long
)

data class ZipExtractResult(
    val filesExtracted: Int,
    val directoriesCreated: Int,
    val bytesExtracted: Long,
    val conflictCopiesCreated: Int
)

/**
 * Streaming ZIP packaging, merge extraction, deterministic folder fingerprinting, and per-device
 * sync baseline persistence for SageSaveSync's flat `/SageSaveSync` FileJump sync engine.
 *
 * - Uses fast compression (`Deflater.BEST_SPEED`) with 64 KB streaming buffers for multi-GB folders.
 * - Preserves full nested subfolder trees, empty directories, and file modification timestamps.
 * - Merge extraction overwrites matching files from the ZIP while keeping extra local files intact.
 * - Guards against Zip-Slip path traversal on every archive entry.
 */
class ZipArchiveEngine(
    context: Context,
    private val fileEngine: WifiDirectAndFileEngine,
    prefsName: String = BASELINE_PREFS_NAME
) {
    private val appContext = context.applicationContext
    private val baselinePrefs = appContext.getSharedPreferences(prefsName, Context.MODE_PRIVATE)

    /**
     * Deterministic prefix shared by all versions of a synced folder's ZIP archive inside `/SageSaveSync`.
     * Example: `WindWakerHD_Plus__9f3a1c2d`
     */
    fun buildArchiveBasePrefix(pairId: String, relativeRootPath: String): String {
        val cleanRel = fileEngine.extractRelativeStoragePath(relativeRootPath)
        val rawSlug = cleanRel
            .replace("/", "_")
            .replace("\\", "_")
            .replace(Regex("[^A-Za-z0-9._-]"), "_")
            .replace(Regex("_+"), "_")
            .trim('_', '.', '-')
            .take(48)
            .ifBlank { "SyncedFolder" }
        val shortHash = sha256Hex(pairId.lowercase()).take(8)
        return "${rawSlug}__${shortHash}"
    }

    /**
     * Builds a versioned archive filename (e.g. `WindWakerHD_Plus__9f3a1c2d_v4.zip`) so every new
     * upload lands cleanly in `/SageSaveSync` with zero filename collision and zero risk of FileJump
     * auto-renaming to `(1).zip` before the older version is cleaned up.
     */
    fun buildVersionedArchiveFileName(pairId: String, relativeRootPath: String, version: Long): String {
        val safeVersion = version.coerceAtLeast(1L)
        return "${buildArchiveBasePrefix(pairId, relativeRootPath)}_v${safeVersion}.zip"
    }

    /**
     * Computes a deterministic content-based folder fingerprint from the scanned local tree.
     *
     * Uses file content SHA-256 hashes + relative paths + byte sizes (rather than raw filesystem
     * timestamps) so Android FUSE / ZIP 2-second timestamp rounding never causes false re-uploads
     * after extracting an archive onto a second device.
     */
    fun computeFolderSnapshot(items: List<ScannedFileItem>): FolderSnapshot {
        if (items.isEmpty()) {
            return FolderSnapshot(
                fingerprint = EMPTY_FINGERPRINT,
                fileCount = 0L,
                directoryCount = 0L,
                totalBytes = 0L,
                newestModifiedEpochMs = 0L
            )
        }

        val sorted = items.sortedBy { it.relativePath.replace("\\", "/").lowercase() }
        val digest = MessageDigest.getInstance("SHA-256")
        var fileCount = 0L
        var dirCount = 0L
        var totalBytes = 0L
        var newestMod = 0L

        for (item in sorted) {
            val normPath = item.relativePath.replace("\\", "/").trim('/')
            if (normPath.isBlank()) continue
            if (item.isDirectory) {
                dirCount++
                digest.update("D|$normPath\n".toByteArray(Charsets.UTF_8))
            } else {
                fileCount++
                totalBytes += item.sizeBytes
                if (item.lastModifiedEpochMs > newestMod) {
                    newestMod = item.lastModifiedEpochMs
                }
                val line = "F|$normPath|${item.sizeBytes}|${item.sha256Hash}\n"
                digest.update(line.toByteArray(Charsets.UTF_8))
            }
        }

        val fingerprint = digest.digest().joinToString("") { "%02x".format(it) }
        return FolderSnapshot(
            fingerprint = fingerprint,
            fileCount = fileCount,
            directoryCount = dirCount,
            totalBytes = totalBytes,
            newestModifiedEpochMs = newestMod
        )
    }

    fun loadLocalBaseline(pairId: String): LocalSyncBaseline {
        val key = pairId.trim().lowercase()
        val version = baselinePrefs.getLong("${key}_version", 0L)
        val localFp = baselinePrefs.getString("${key}_local_fp", "").orEmpty()
        val cloudFp = baselinePrefs.getString("${key}_cloud_fp", "").orEmpty()
        val epochMs = baselinePrefs.getLong("${key}_epoch_ms", 0L)
        return LocalSyncBaseline(
            pairId = pairId,
            lastSyncedVersion = version,
            lastSyncedLocalFingerprint = localFp,
            lastSyncedCloudFingerprint = cloudFp,
            lastSyncedEpochMs = epochMs
        )
    }

    fun saveLocalBaseline(baseline: LocalSyncBaseline) {
        val key = baseline.pairId.trim().lowercase()
        baselinePrefs.edit()
            .putLong("${key}_version", baseline.lastSyncedVersion)
            .putString("${key}_local_fp", baseline.lastSyncedLocalFingerprint)
            .putString("${key}_cloud_fp", baseline.lastSyncedCloudFingerprint)
            .putLong("${key}_epoch_ms", baseline.lastSyncedEpochMs)
            .apply()
    }

    fun clearLocalBaseline(pairId: String) {
        val key = pairId.trim().lowercase()
        baselinePrefs.edit()
            .remove("${key}_version")
            .remove("${key}_local_fp")
            .remove("${key}_cloud_fp")
            .remove("${key}_epoch_ms")
            .apply()
    }

    fun getTempZipCacheDir(): File {
        val dir = File(appContext.cacheDir, TEMP_ZIP_DIR_NAME)
        if (!dir.exists()) {
            dir.mkdirs()
        }
        return dir
    }

    /**
     * Removes any leftover temporary `.zip` files from previous interrupted/crashed sync runs.
     */
    fun sweepStaleTempZips() {
        try {
            val dir = getTempZipCacheDir()
            dir.listFiles()?.forEach { f ->
                if (f.isFile && f.name.endsWith(".zip", ignoreCase = true)) {
                    f.delete()
                }
            }
        } catch (_: Exception) {
        }
    }

    /**
     * Checks that the device has enough free temporary cache space before building or downloading
     * a large archive.
     */
    fun checkSufficientCacheSpace(estimatedBytesNeeded: Long): Result<Unit> {
        val cacheDir = getTempZipCacheDir()
        val usable = try {
            cacheDir.usableSpace
        } catch (_: Exception) {
            Long.MAX_VALUE
        }
        // Require at least the estimated bytes + 8 MB safety headroom when usableSpace is reported (>0)
        val required = estimatedBytesNeeded.coerceAtLeast(0L) + 8L * 1024L * 1024L
        if (usable > 0L && usable < required) {
            val availMb = usable / (1024.0 * 1024.0)
            val needMb = required / (1024.0 * 1024.0)
            return Result.failure(
                IOException(
                    "Not enough free storage space for temporary ZIP (need ~%.1f MB, only %.1f MB available)."
                        .format(needMb, availMb)
                )
            )
        }
        return Result.success(Unit)
    }

    /**
     * Streams all scanned local files and directories into a fast-compressed (`Deflater.BEST_SPEED`)
     * temporary `.zip` archive in app cache.
     *
     * Preserves nested subdirectories, empty folders, and original file modification timestamps.
     * Supports cancellation mid-stream and deletes the partial ZIP file on any error or cancel.
     */
    suspend fun zipScannedItemsToTempFile(
        archiveFileName: String,
        scannedItems: List<ScannedFileItem>,
        isCancelled: () -> Boolean,
        onProgress: (processedBytes: Long, totalBytes: Long, currentItem: String, processedItems: Int, totalItems: Int) -> Unit
    ): Result<ZipBuildResult> = withContext(Dispatchers.IO) {
        val totalSourceBytes = scannedItems.filterNot { it.isDirectory }.sumOf { it.sizeBytes }
        // Fast-compressed ZIP usually shrinks or stays close to source; require conservative 50% + 8MB headroom
        val minRequiredSpace = (totalSourceBytes / 2L).coerceAtLeast(4L * 1024L * 1024L)
        checkSufficientCacheSpace(minRequiredSpace).onFailure { return@withContext Result.failure(it) }

        val safeTempName = "up_${System.currentTimeMillis()}_${archiveFileName.replace(Regex("[^A-Za-z0-9._-]"), "_")}"
        val tempZip = File(getTempZipCacheDir(), safeTempName)
        val buffer = ByteArray(STREAM_BUFFER_SIZE)

        val sortedItems = scannedItems.sortedWith(
            compareBy<ScannedFileItem> { !it.isDirectory }
                .thenBy { it.relativePath.replace("\\", "/").lowercase() }
        )
        val totalItems = sortedItems.size.coerceAtLeast(1)
        var processedItems = 0
        var processedBytes = 0L
        var lastReportedBytes = 0L
        var entriesWritten = 0
        val addedDirectoryEntries = mutableSetOf<String>()

        try {
            ZipOutputStream(BufferedOutputStream(FileOutputStream(tempZip), STREAM_BUFFER_SIZE)).use { zos ->
                zos.setLevel(Deflater.BEST_SPEED)

                for (item in sortedItems) {
                    if (isCancelled()) {
                        throw CancellationException("Sync canceled during zipping")
                    }

                    val normPath = item.relativePath.replace("\\", "/").trim('/')
                    if (normPath.isBlank()) continue
                    processedItems++

                    if (item.isDirectory) {
                        val dirEntryName = "$normPath/"
                        if (addedDirectoryEntries.add(dirEntryName.lowercase())) {
                            val dirEntry = ZipEntry(dirEntryName).apply {
                                time = item.lastModifiedEpochMs.coerceAtLeast(1000L)
                            }
                            zos.putNextEntry(dirEntry)
                            zos.closeEntry()
                            entriesWritten++
                        }
                        onProgress(processedBytes, totalSourceBytes, normPath, processedItems, totalItems)
                    } else {
                        val inputStream = fileEngine.openInputStreamForLocalItem(item.localUriOrPath)
                            ?: if (item.rawBytes.isNotEmpty() || item.sizeBytes == 0L) {
                                item.rawBytes.inputStream()
                            } else {
                                throw IOException("Cannot read local file '${item.relativePath}' for zipping. Verify All Files Access permission.")
                            }

                        val fileEntry = ZipEntry(normPath).apply {
                            time = item.lastModifiedEpochMs.coerceAtLeast(1000L)
                        }
                        zos.putNextEntry(fileEntry)

                        inputStream.use { input ->
                            while (true) {
                                if (isCancelled()) {
                                    throw CancellationException("Sync canceled during zipping")
                                }
                                val read = input.read(buffer)
                                if (read <= 0) break
                                zos.write(buffer, 0, read)
                                processedBytes += read
                                if (processedBytes - lastReportedBytes >= PROGRESS_THROTTLE_BYTES) {
                                    lastReportedBytes = processedBytes
                                    onProgress(processedBytes, totalSourceBytes, normPath, processedItems, totalItems)
                                }
                            }
                        }
                        zos.closeEntry()
                        entriesWritten++
                        onProgress(processedBytes, totalSourceBytes, normPath, processedItems, totalItems)
                    }
                }
                zos.finish()
            }

            if (!tempZip.exists() || tempZip.length() <= 0L) {
                throw IOException("Generated ZIP archive is empty or missing.")
            }

            Result.success(
                ZipBuildResult(
                    zipFile = tempZip,
                    compressedSizeBytes = tempZip.length(),
                    entriesWritten = entriesWritten,
                    sourceBytesProcessed = processedBytes
                )
            )
        } catch (e: CancellationException) {
            safeDeleteFile(tempZip)
            throw e
        } catch (e: Exception) {
            safeDeleteFile(tempZip)
            Log.w(TAG, "zipScannedItemsToTempFile failed: ${e.message}")
            Result.failure(e)
        }
    }

    /**
     * Validates and merge-extracts a downloaded `.zip` archive directly into `targetRootPath`
     * (`/storage/emulated/0/<RelativePath>`):
     * - Creates `targetRootPath` and all nested subdirectories automatically.
     * - Strictly guards every entry against Zip-Slip path traversal (`..`, absolute paths, etc.).
     * - Overwrites matching files present in the ZIP and **keeps all extra local files untouched**.
     * - Restores original file modification timestamps.
     * - Supports `KEEP_BOTH` conflict backup copies when `backupConflictingLocalFiles = true`.
     */
    suspend fun extractZipToLocalFolder(
        zipFile: File,
        targetRootPath: String,
        backupConflictingLocalFiles: Boolean = false,
        conflictDeviceSuffix: String = "local",
        isCancelled: () -> Boolean,
        onProgress: (extractedBytes: Long, estimatedTotalBytes: Long, currentEntry: String, extractedCount: Int) -> Unit
    ): Result<ZipExtractResult> = withContext(Dispatchers.IO) {
        if (!zipFile.exists() || zipFile.length() < 22L) {
            return@withContext Result.failure(IOException("Downloaded ZIP archive is missing or corrupted."))
        }

        // Verify ZIP central directory and compute total uncompressed size for accurate % progress
        var totalUncompressedBytes = 0L
        var totalEntries = 0
        try {
            ZipFile(zipFile).use { zf ->
                val entries = zf.entries()
                while (entries.hasMoreElements()) {
                    val e = entries.nextElement()
                    totalEntries++
                    if (!e.isDirectory && e.size > 0L) {
                        totalUncompressedBytes += e.size
                    }
                }
            }
        } catch (e: Exception) {
            return@withContext Result.failure(IOException("Downloaded file is not a valid ZIP archive: ${e.localizedMessage}", e))
        }

        val canonicalBase = fileEngine.resolveToCanonicalStoragePath(targetRootPath)
        val rootDir = File(canonicalBase)
        try {
            if (!rootDir.exists()) {
                rootDir.mkdirs()
            }
        } catch (_: Exception) {
        }
        val rootCanonicalPrefix = rootDir.canonicalPath.trimEnd(File.separatorChar) + File.separator
        val buffer = ByteArray(STREAM_BUFFER_SIZE)

        var filesExtracted = 0
        var dirsCreated = 0
        var conflictCopies = 0
        var extractedBytes = 0L
        var lastReportedBytes = 0L
        val targetBytesForProgress = totalUncompressedBytes.coerceAtLeast(zipFile.length())

        try {
            ZipInputStream(BufferedInputStream(FileInputStream(zipFile), STREAM_BUFFER_SIZE)).use { zis ->
                while (true) {
                    if (isCancelled()) {
                        throw CancellationException("Sync canceled during extraction")
                    }
                    val entry = zis.nextEntry ?: break
                    val rawName = entry.name.replace("\\", "/")

                    // Zip-Slip security check: reject absolute paths, drive letters, and parent traversals
                    val cleanRelPath = validateSafeRelativeEntryPath(rawName)
                        ?: throw SecurityException("Blocked unsafe ZIP entry path: '${entry.name}'")

                    val targetFile = File(rootDir, cleanRelPath)
                    val targetCanonical = targetFile.canonicalPath
                    if (targetCanonical != rootDir.canonicalPath && !targetCanonical.startsWith(rootCanonicalPrefix)) {
                        throw SecurityException("Blocked Zip-Slip path escape for '${entry.name}'")
                    }

                    val entryTime = entry.time.takeIf { it > 0L } ?: System.currentTimeMillis()

                    if (entry.isDirectory || rawName.endsWith("/")) {
                        if (!targetFile.exists()) {
                            targetFile.mkdirs()
                        }
                        try {
                            targetFile.setLastModified(entryTime)
                        } catch (_: Exception) {
                        }
                        dirsCreated++
                        onProgress(extractedBytes, targetBytesForProgress, cleanRelPath, filesExtracted + dirsCreated)
                    } else {
                        targetFile.parentFile?.mkdirs()

                        if (backupConflictingLocalFiles && targetFile.exists() && targetFile.isFile) {
                            val backupFile = buildConflictBackupFile(targetFile, conflictDeviceSuffix)
                            try {
                                targetFile.copyTo(backupFile, overwrite = true)
                                backupFile.setLastModified(targetFile.lastModified())
                                conflictCopies++
                            } catch (e: Exception) {
                                Log.w(TAG, "Could not create conflict copy for ${targetFile.name}: ${e.message}")
                            }
                        }

                        // Stream directly from ZipInputStream to disk (with FUSE delete-before-write & SAF fallback)
                        val directBytes = writeZipEntryDirectOrFallback(
                            zis = zis,
                            rootPath = canonicalBase,
                            cleanRelPath = cleanRelPath,
                            targetFile = targetFile,
                            entryTime = entryTime,
                            buffer = buffer,
                            isCancelled = isCancelled,
                            onChunkBytes = { chunk ->
                                extractedBytes += chunk
                                if (extractedBytes - lastReportedBytes >= PROGRESS_THROTTLE_BYTES) {
                                    lastReportedBytes = extractedBytes
                                    onProgress(extractedBytes, targetBytesForProgress, cleanRelPath, filesExtracted + dirsCreated)
                                }
                            }
                        )
                        if (directBytes < 0L) {
                            throw IOException("Failed writing extracted file '$cleanRelPath' to '$canonicalBase'.")
                        }
                        filesExtracted++
                        onProgress(extractedBytes, targetBytesForProgress, cleanRelPath, filesExtracted + dirsCreated)
                    }
                    zis.closeEntry()
                }
            }

            Result.success(
                ZipExtractResult(
                    filesExtracted = filesExtracted,
                    directoriesCreated = dirsCreated,
                    bytesExtracted = extractedBytes,
                    conflictCopiesCreated = conflictCopies
                )
            )
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            Log.w(TAG, "extractZipToLocalFolder failed: ${e.message}")
            Result.failure(e)
        }
    }

    private suspend fun writeZipEntryDirectOrFallback(
        zis: ZipInputStream,
        rootPath: String,
        cleanRelPath: String,
        targetFile: File,
        entryTime: Long,
        buffer: ByteArray,
        isCancelled: () -> Boolean,
        onChunkBytes: (Int) -> Unit
    ): Long {
        // First attempt direct File streaming (fast path on /storage/emulated/0/... with All Files Access)
        val tmpOut = File(targetFile.parentFile ?: File(rootPath), ".sagesync_tmp_${System.nanoTime()}_${targetFile.name}")
        try {
            var written = 0L
            BufferedOutputStream(FileOutputStream(tmpOut), STREAM_BUFFER_SIZE).use { out ->
                while (true) {
                    if (isCancelled()) {
                        throw CancellationException("Sync canceled during extraction")
                    }
                    val read = zis.read(buffer)
                    if (read <= 0) break
                    out.write(buffer, 0, read)
                    written += read
                    onChunkBytes(read)
                }
                out.flush()
            }

            // Atomically replace existing file (handling Android FUSE overwrite restrictions cleanly)
            if (targetFile.exists()) {
                targetFile.delete()
            }
            if (!tmpOut.renameTo(targetFile)) {
                tmpOut.inputStream().use { input ->
                    targetFile.outputStream().use { output ->
                        input.copyTo(output, STREAM_BUFFER_SIZE)
                    }
                }
                tmpOut.delete()
            }
            try {
                targetFile.setLastModified(entryTime)
            } catch (_: Exception) {
            }
            return written
        } catch (e: CancellationException) {
            safeDeleteFile(tmpOut)
            throw e
        } catch (directError: Exception) {
            safeDeleteFile(tmpOut)
            Log.w(TAG, "Direct extract failed for '$cleanRelPath' (${directError.message}), trying SAF fallback")
        }

        // Fallback: stream remaining/full entry via SAF DocumentTree (e.g. Android/data/<pkg> on Android 11+)
        val nonClosingStream = object : java.io.InputStream() {
            override fun read(): Int = zis.read()
            override fun read(b: ByteArray, off: Int, len: Int): Int {
                if (isCancelled()) throw CancellationException("Sync canceled during extraction")
                val r = zis.read(b, off, len)
                if (r > 0) onChunkBytes(r)
                return r
            }
        }
        val writtenSaf = fileEngine.writeLocalStreamToFile(
            pairLocalUriOrPath = rootPath,
            relativePath = cleanRelPath,
            fileName = targetFile.name,
            mimeType = fileEngine.guessMimeType(targetFile.name),
            inputStream = nonClosingStream,
            targetLastModifiedEpochMs = entryTime
        )
        return writtenSaf?.sizeBytes ?: -1L
    }

    private fun buildConflictBackupFile(original: File, deviceSuffix: String): File {
        val safeSuffix = deviceSuffix.replace(Regex("[^A-Za-z0-9_-]"), "_").take(20).ifBlank { "local" }
        val name = original.name
        val dotIdx = name.lastIndexOf('.')
        val backupName = if (dotIdx > 0) {
            "${name.substring(0, dotIdx)}_conflict_${safeSuffix}${name.substring(dotIdx)}"
        } else {
            "${name}_conflict_${safeSuffix}"
        }
        return File(original.parentFile, backupName)
    }

    fun validateSafeRelativeEntryPath(rawEntryName: String): String? {
        val normalized = rawEntryName.replace("\\", "/")
        if (normalized.isBlank()) return null
        if (normalized.startsWith("/") || normalized.contains(":")) return null
        val trimmed = normalized.trim('/')
        if (trimmed.isBlank()) return null
        val segments = trimmed.split("/")
        if (segments.any { it.isBlank() || it == "." || it == ".." }) return null
        return segments.joinToString("/")
    }

    fun safeDeleteFile(file: File?) {
        if (file == null) return
        try {
            if (file.exists()) {
                file.delete()
            }
        } catch (_: Exception) {
        }
    }

    private fun sha256Hex(input: String): String {
        val digest = MessageDigest.getInstance("SHA-256")
        return digest.digest(input.toByteArray(Charsets.UTF_8)).joinToString("") { "%02x".format(it) }
    }

    companion object {
        private const val TAG = "ZipArchiveEngine"
        private const val BASELINE_PREFS_NAME = "sagesavesync_zip_baselines"
        private const val TEMP_ZIP_DIR_NAME = "sagesavesync_temp_zips"
        private const val STREAM_BUFFER_SIZE = 64 * 1024
        private const val PROGRESS_THROTTLE_BYTES = 131_072L
        const val EMPTY_FINGERPRINT = "EMPTY_FOLDER_SNAPSHOT"
    }
}
