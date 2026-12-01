package com.example.data

import android.annotation.SuppressLint
import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.content.IntentFilter
import android.net.Uri
import android.net.wifi.p2p.WifiP2pConfig
import android.net.wifi.p2p.WifiP2pDevice
import android.net.wifi.p2p.WifiP2pInfo
import android.net.wifi.p2p.WifiP2pManager
import android.os.Build
import android.os.Environment
import android.os.Looper
import android.provider.DocumentsContract
import android.provider.OpenableColumns
import android.util.Base64
import android.util.Log
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.withContext
import org.json.JSONArray
import org.json.JSONObject
import java.io.BufferedReader
import java.io.File
import java.io.InputStreamReader
import java.io.OutputStreamWriter
import java.io.PrintWriter
import java.net.Inet4Address
import java.net.InetSocketAddress
import java.net.NetworkInterface
import java.net.ServerSocket
import java.net.Socket
import java.net.URLDecoder
import java.security.MessageDigest

data class ScannedFileItem(
    val relativePath: String,
    val fileName: String,
    val mimeType: String,
    val sizeBytes: Long,
    val lastModifiedEpochMs: Long,
    val sha256Hash: String,
    val localUriOrPath: String,
    val contentPreview: String,
    val isDirectory: Boolean = false,
    val rawBytes: ByteArray = ByteArray(0)
)

data class WifiDirectPeerUi(
    val deviceName: String,
    val deviceAddress: String,
    val statusText: String,
    val isGroupOwner: Boolean
)

data class WifiDirectState(
    val isWifiP2pEnabled: Boolean = false,
    val isDiscovering: Boolean = false,
    val isSocketServerRunning: Boolean = false,
    val localIpAddress: String = "0.0.0.0",
    val socketPort: Int = 8988,
    val connectionStatus: String = "Ready for Wi-Fi Direct / LAN P2P",
    val groupOwnerIp: String? = null,
    val isConnected: Boolean = false,
    val peers: List<WifiDirectPeerUi> = emptyList()
)

class WifiDirectAndFileEngine(private val context: Context) {

    internal val appContext: Context = context.applicationContext
    private val wifiP2pManager: WifiP2pManager? =
        appContext.getSystemService(Context.WIFI_P2P_SERVICE) as? WifiP2pManager
    private var wifiP2pChannel: WifiP2pManager.Channel? = null
    private var p2pReceiver: BroadcastReceiver? = null
    private var serverSocket: ServerSocket? = null

    private data class CachedHashEntry(
        val sizeBytes: Long,
        val lastModifiedEpochMs: Long,
        val sha256Hash: String,
        val contentPreview: String
    )

    private val fileHashCache = java.util.concurrent.ConcurrentHashMap<String, CachedHashEntry>()

    private val _wifiState = MutableStateFlow(
        WifiDirectState(localIpAddress = resolveLocalIpv4Address())
    )
    val wifiState: StateFlow<WifiDirectState> = _wifiState.asStateFlow()

    val currentDeviceId: String by lazy {
        val prefs = appContext.getSharedPreferences("sagesavesync_device_prefs", Context.MODE_PRIVATE)
        val existing = prefs.getString("device_id", null)
        if (!existing.isNullOrBlank()) {
            existing
        } else {
            val generated = "dev_${Build.MODEL.replace(Regex("[^a-zA-Z0-9]"), "_").lowercase()}_${(1000..9999).random()}"
            prefs.edit().putString("device_id", generated).apply()
            generated
        }
    }

    val currentDeviceName: String by lazy {
        val manufacturer = Build.MANUFACTURER.replaceFirstChar { it.uppercase() }
        val model = Build.MODEL
        if (model.startsWith(manufacturer, ignoreCase = true)) model else "$manufacturer $model"
    }

    /**
     * Checks whether the app currently has "Manage All Files" (All Files Access) permission
     * so it can read/write identical /storage/emulated/0/... paths across multiple devices.
     */
    fun hasAllFilesAccessPermission(): Boolean {
        return if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) {
            try {
                Environment.isExternalStorageManager()
            } catch (_: Throwable) {
                true
            }
        } else {
            true
        }
    }

    /**
     * Converts an Android SAF URI (like content://com.android.externalstorage.documents/tree/primary%3Aspice)
     * or relative path into an exact, canonical shared storage path (like /storage/emulated/0/spice)
     * so Device 1 and Device 2 read and write to the EXACT same folder path!
     */
    fun resolveToCanonicalStoragePath(uriOrPath: String): String {
        val trimmed = uriOrPath.trim()
        if (trimmed.startsWith("/")) {
            return trimmed
        }
        if (trimmed.startsWith("internal://workspace/")) {
            val folderKey = trimmed.removePrefix("internal://workspace/")
            val extRoot = Environment.getExternalStorageDirectory()
            return if (hasAllFilesAccessPermission() && extRoot != null) {
                File(extRoot, "SageSaveSync/$folderKey").absolutePath
            } else {
                File(getWorkspaceRootDir(), folderKey).absolutePath
            }
        }
        if (trimmed.startsWith("content://")) {
            try {
                val uri = Uri.parse(trimmed)
                val docId = when {
                    isTreeUri(uri) -> DocumentsContract.getTreeDocumentId(uri)
                    DocumentsContract.isDocumentUri(appContext, uri) -> DocumentsContract.getDocumentId(uri)
                    else -> URLDecoder.decode(trimmed.substringAfterLast('/'), "UTF-8")
                }
                if (docId.startsWith("primary:")) {
                    val rel = docId.removePrefix("primary:").trimStart('/')
                    val base = Environment.getExternalStorageDirectory()?.absolutePath ?: "/storage/emulated/0"
                    return if (rel.isEmpty()) base else "$base/$rel"
                } else if (docId.contains(":")) {
                    val split = docId.split(":", limit = 2)
                    val volume = split[0]
                    val rel = split.getOrElse(1) { "" }.trimStart('/')
                    return if (volume.equals("home", ignoreCase = true)) {
                        val base = Environment.getExternalStorageDirectory()?.absolutePath ?: "/storage/emulated/0"
                        "$base/Documents/$rel".trimEnd('/')
                    } else {
                        "/storage/$volume/$rel".trimEnd('/')
                    }
                }
            } catch (e: Exception) {
                Log.w("FileEngine", "Could not decode SAF URI to canonical path: ${e.message}")
            }
        }
        val base = Environment.getExternalStorageDirectory()?.absolutePath ?: "/storage/emulated/0"
        return "$base/${trimmed.trimStart('/')}"
    }

    /**
     * Converts any local storage path (e.g. `/storage/emulated/0/DOS Games` or
     * `/storage/emulated/0/Android/data/com.something.something`) or SAF URI into its exact
     * relative path from Internal Storage root (`DOS Games` or `Android/data/com.something.something`).
     * This exact relative path is mirrored 1:1 under `SageSaveSync/<relativeRootPath>` on FileJump!
     */
    fun extractRelativeStoragePath(uriOrPath: String): String {
        val canonical = resolveToCanonicalStoragePath(uriOrPath).replace("\\", "/").trimEnd('/')
        val base = getPrimaryExternalStoragePath().replace("\\", "/").trimEnd('/')
        val rel = when {
            canonical.startsWith("$base/", ignoreCase = true) -> {
                canonical.substring(base.length + 1)
            }
            canonical.startsWith("/storage/emulated/0/", ignoreCase = true) -> {
                canonical.removePrefix("/storage/emulated/0/")
            }
            canonical.startsWith("/sdcard/", ignoreCase = true) -> {
                canonical.removePrefix("/sdcard/")
            }
            else -> {
                canonical.trimStart('/')
            }
        }.trim('/')

        // Normalize Android/Data casing to standard Android/data
        return if (rel.startsWith("Android/Data/", ignoreCase = true)) {
            "Android/data/" + rel.substring("Android/Data/".length)
        } else if (rel.equals("Android/Data", ignoreCase = true)) {
            "Android/data"
        } else {
            rel.ifBlank { "SyncedFolder" }
        }
    }

    /**
     * Converts a FileJump relative path (such as `DOS Games` or `Android/data/com.something.something`)
     * into the exact local Internal Storage path on this device (`/storage/emulated/0/DOS Games`).
     */
    fun resolveRelativePathToLocalStorage(relativeRootPath: String): String {
        val base = getPrimaryExternalStoragePath().trimEnd('/')
        val cleanRel = extractRelativeStoragePath(relativeRootPath)
        return "$base/$cleanRel"
    }

    /**
     * Deterministic pair ID based on the normalized relative path from Internal Storage
     * so Device 1 and Device 2 always map the same folder (`DOS Games` or `Android/data/com.foo`)
     * to the exact same pair ID.
     */
    fun buildCanonicalPairId(relativeRootPath: String): String {
        val cleanRel = extractRelativeStoragePath(relativeRootPath)
        val slug = cleanRel.lowercase().replace(Regex("[^a-z0-9/]"), "_").replace("/", "__")
        return "pair_$slug"
    }

    /**
     * Remembers a granted SAF DocumentTree URI for a given canonical path (especially useful for
     * `/storage/emulated/0/Android/data/<package>` on Android 11+ where direct java.io.File writes
     * may be blocked by the OS).
     */
    fun rememberSafTreeUriForPath(canonicalOrRelativePath: String, treeUri: Uri) {
        val rel = extractRelativeStoragePath(canonicalOrRelativePath).lowercase()
        val prefs = appContext.getSharedPreferences("sagesavesync_saf_trees", Context.MODE_PRIVATE)
        prefs.edit().putString("saf_tree_$rel", treeUri.toString()).apply()
    }

    fun getRememberedSafTreeUriForPath(canonicalOrRelativePath: String): Uri? {
        val rel = extractRelativeStoragePath(canonicalOrRelativePath).lowercase()
        val prefs = appContext.getSharedPreferences("sagesavesync_saf_trees", Context.MODE_PRIVATE)
        val saved = prefs.getString("saf_tree_$rel", null) ?: return null
        return try {
            Uri.parse(saved)
        } catch (_: Exception) {
            null
        }
    }

    /**
     * Lists subdirectories inside a given storage directory (e.g., /storage/emulated/0)
     * for the built-in Direct Path Folder Browser.
     */
    suspend fun listStorageDirectories(parentPath: String): List<File> = withContext(Dispatchers.IO) {
        val dir = File(parentPath)
        if (!dir.exists() || !dir.isDirectory) return@withContext emptyList()
        dir.listFiles()
            ?.filter { it.isDirectory && !it.name.startsWith(".") }
            ?.sortedBy { it.name.lowercase() }
            .orEmpty()
    }

    fun getPrimaryExternalStoragePath(): String {
        return Environment.getExternalStorageDirectory()?.absolutePath ?: "/storage/emulated/0"
    }

    fun getWorkspaceRootDir(): File {
        val root = File(appContext.filesDir, "sync_workspaces")
        if (!root.exists()) root.mkdirs()
        return root
    }

    suspend fun ensureDefaultWorkspaceSeeded(
        folderKey: String,
        defaultFiles: Map<String, String>
    ): File = withContext(Dispatchers.IO) {
        val dir = File(getWorkspaceRootDir(), folderKey)
        if (!dir.exists()) {
            dir.mkdirs()
        }
        val existingFiles = dir.listFiles()
        if (existingFiles.isNullOrEmpty()) {
            defaultFiles.forEach { (fileName, content) ->
                val target = File(dir, fileName)
                target.parentFile?.mkdirs()
                target.writeText(content)
            }
        }
        dir
    }

    /**
     * Scans a sync folder or file.
     * Always resolves to the canonical filesystem path first if All Files Access is granted
     * or if the path exists on disk, ensuring both folders (including empty subfolders!)
     * and binary/text files are scanned and indexed.
     */
    suspend fun scanSyncTarget(
        localUriOrPath: String,
        includeSubfolders: Boolean
    ): List<ScannedFileItem> = withContext(Dispatchers.IO) {
        val canonicalPath = resolveToCanonicalStoragePath(localUriOrPath)
        val canonicalFile = File(canonicalPath)
        val rememberedSafUri = getRememberedSafTreeUriForPath(canonicalPath)

        when {
            canonicalFile.exists() && canonicalFile.isDirectory && canonicalFile.listFiles() != null -> {
                scanLocalDirectory(canonicalFile, canonicalFile, includeSubfolders)
            }
            canonicalFile.exists() && canonicalFile.isFile -> {
                listOf(scanLocalFile(canonicalFile, canonicalFile.parentFile ?: canonicalFile))
            }
            localUriOrPath.startsWith("content://") -> {
                val uri = Uri.parse(localUriOrPath)
                rememberSafTreeUriForPath(canonicalPath, uri)
                if (DocumentsContract.isDocumentUri(appContext, uri) && !isTreeUri(uri)) {
                    scanSingleSafDocument(uri)?.let { listOf(it) } ?: emptyList()
                } else {
                    scanSafDocumentTree(uri, includeSubfolders)
                }
            }
            rememberedSafUri != null -> {
                scanSafDocumentTree(rememberedSafUri, includeSubfolders)
            }
            else -> {
                // Directory doesn't exist yet on this target device — create it so incoming files can land here!
                try {
                    canonicalFile.mkdirs()
                } catch (_: Exception) {
                }
                emptyList()
            }
        }
    }

    private fun isTreeUri(uri: Uri): Boolean {
        return uri.pathSegments.contains("tree")
    }

    private fun scanLocalDirectory(
        rootDir: File,
        currentDir: File,
        includeSubfolders: Boolean
    ): List<ScannedFileItem> {
        val results = mutableListOf<ScannedFileItem>()
        val children = currentDir.listFiles()?.sortedBy { it.name } ?: return results
        for (child in children) {
            val relPath = child.relativeTo(rootDir).path.replace("\\", "/").ifBlank { child.name }
            if (child.isDirectory) {
                // Record the directory entry itself so empty or nested subfolders are created on Device 2!
                results.add(
                    ScannedFileItem(
                        relativePath = relPath,
                        fileName = child.name,
                        mimeType = FOLDER_MIME_TYPE,
                        sizeBytes = 0L,
                        lastModifiedEpochMs = child.lastModified().coerceAtLeast(1000L),
                        sha256Hash = "DIR_${relPath.hashCode()}",
                        localUriOrPath = child.absolutePath,
                        contentPreview = "$FOLDER_PAYLOAD_PREFIX$relPath",
                        isDirectory = true,
                        rawBytes = ByteArray(0)
                    )
                )
                if (includeSubfolders) {
                    results.addAll(scanLocalDirectory(rootDir, child, true))
                }
            } else if (child.isFile) {
                results.add(scanLocalFile(child, rootDir))
            }
        }
        return results
    }

    private fun scanLocalFile(file: File, rootDir: File): ScannedFileItem {
        val relPath = file.relativeTo(rootDir).path.replace("\\", "/").ifBlank { file.name }
        val fileLen = file.length()
        val fileLastMod = file.lastModified()
        val absPath = file.absolutePath

        val cached = fileHashCache[absPath]
        if (cached != null && cached.sizeBytes == fileLen && cached.lastModifiedEpochMs == fileLastMod && cached.sha256Hash.isNotBlank()) {
            return ScannedFileItem(
                relativePath = relPath,
                fileName = file.name,
                mimeType = guessMimeType(file.name),
                sizeBytes = fileLen,
                lastModifiedEpochMs = fileLastMod,
                sha256Hash = cached.sha256Hash,
                localUriOrPath = absPath,
                contentPreview = cached.contentPreview,
                isDirectory = false,
                rawBytes = ByteArray(0)
            )
        }

        val (sha256, previewSlice) = try {
            file.inputStream().use { stream ->
                computeStreamingSha256AndPreview(stream)
            }
        } catch (_: Exception) {
            computeSha256(ByteArray(0)) to ByteArray(0)
        }
        val encodedPayload = encodePayloadEnvelope(bytes = previewSlice)
        fileHashCache[absPath] = CachedHashEntry(
            sizeBytes = fileLen,
            lastModifiedEpochMs = fileLastMod,
            sha256Hash = sha256,
            contentPreview = encodedPayload
        )
        return ScannedFileItem(
            relativePath = relPath,
            fileName = file.name,
            mimeType = guessMimeType(file.name),
            sizeBytes = fileLen,
            lastModifiedEpochMs = fileLastMod,
            sha256Hash = sha256,
            localUriOrPath = absPath,
            contentPreview = encodedPayload,
            isDirectory = false,
            rawBytes = ByteArray(0)
        )
    }

    private fun computeStreamingSha256AndPreview(
        inputStream: java.io.InputStream,
        maxPreviewBytes: Int = 512
    ): Pair<String, ByteArray> {
        val digest = MessageDigest.getInstance("SHA-256")
        val buffer = ByteArray(64 * 1024)
        val previewOut = java.io.ByteArrayOutputStream(minOf(maxPreviewBytes, 512))
        var totalRead = 0L
        while (true) {
            val read = inputStream.read(buffer)
            if (read <= 0) break
            digest.update(buffer, 0, read)
            if (previewOut.size() < maxPreviewBytes) {
                val toCopy = minOf(read, maxPreviewBytes - previewOut.size())
                previewOut.write(buffer, 0, toCopy)
            }
            totalRead += read
        }
        val hashHex = digest.digest().joinToString("") { "%02x".format(it) }
        return hashHex to previewOut.toByteArray()
    }

    /**
     * Opens a streaming `InputStream` for any local file path or SAF `content://` URI
     * so large multi-hundred-megabyte files can be streamed directly to FileJump without
     * loading the entire file into a `ByteArray` in RAM.
     */
    fun openInputStreamForLocalItem(localUriOrPath: String): java.io.InputStream? {
        val trimmed = localUriOrPath.trim()
        if (trimmed.isBlank()) return null
        return try {
            if (trimmed.startsWith("content://")) {
                appContext.contentResolver.openInputStream(Uri.parse(trimmed))
            } else {
                val f = File(trimmed)
                if (f.exists() && f.isFile) {
                    f.inputStream()
                } else {
                    val canonical = File(resolveToCanonicalStoragePath(trimmed))
                    if (canonical.exists() && canonical.isFile) canonical.inputStream() else null
                }
            }
        } catch (_: Exception) {
            null
        }
    }

    private fun scanSingleSafDocument(uri: Uri): ScannedFileItem? {
        val resolver = appContext.contentResolver
        var displayName = uri.lastPathSegment?.substringAfterLast('/') ?: "synced_file.dat"
        var sizeBytes = 0L
        var lastModified = System.currentTimeMillis()
        val mimeType = resolver.getType(uri) ?: guessMimeType(displayName)

        try {
            resolver.query(uri, null, null, null, null)?.use { cursor ->
                if (cursor.moveToFirst()) {
                    val nameIdx = cursor.getColumnIndex(OpenableColumns.DISPLAY_NAME)
                    if (nameIdx >= 0 && !cursor.isNull(nameIdx)) {
                        displayName = cursor.getString(nameIdx)
                    }
                    val sizeIdx = cursor.getColumnIndex(OpenableColumns.SIZE)
                    if (sizeIdx >= 0 && !cursor.isNull(sizeIdx)) {
                        sizeBytes = cursor.getLong(sizeIdx)
                    }
                    val modIdx = cursor.getColumnIndex(DocumentsContract.Document.COLUMN_LAST_MODIFIED)
                    if (modIdx >= 0 && !cursor.isNull(modIdx)) {
                        lastModified = cursor.getLong(modIdx)
                    }
                }
            }
        } catch (e: Exception) {
            Log.w("FileEngine", "Failed reading single SAF document metadata: ${e.message}")
        }

        val (sha256, previewSlice) = try {
            resolver.openInputStream(uri)?.use { computeStreamingSha256AndPreview(it) }
                ?: (computeSha256(ByteArray(0)) to ByteArray(0))
        } catch (_: Exception) {
            computeSha256(ByteArray(0)) to ByteArray(0)
        }
        val encodedPayload = encodePayloadEnvelope(bytes = previewSlice)

        return ScannedFileItem(
            relativePath = displayName,
            fileName = displayName,
            mimeType = mimeType,
            sizeBytes = sizeBytes,
            lastModifiedEpochMs = lastModified,
            sha256Hash = sha256,
            localUriOrPath = uri.toString(),
            contentPreview = encodedPayload,
            isDirectory = false,
            rawBytes = ByteArray(0)
        )
    }

    private fun scanSafDocumentTree(
        treeUri: Uri,
        includeSubfolders: Boolean
    ): List<ScannedFileItem> {
        val results = mutableListOf<ScannedFileItem>()
        val resolver = appContext.contentResolver
        val rootDocId = try {
            DocumentsContract.getTreeDocumentId(treeUri)
        } catch (_: Exception) {
            return scanSingleSafDocument(treeUri)?.let { listOf(it) } ?: emptyList()
        }

        fun traverse(parentDocId: String, prefix: String) {
            val childrenUri = DocumentsContract.buildChildDocumentsUriUsingTree(treeUri, parentDocId)
            val projection = arrayOf(
                DocumentsContract.Document.COLUMN_DOCUMENT_ID,
                DocumentsContract.Document.COLUMN_DISPLAY_NAME,
                DocumentsContract.Document.COLUMN_MIME_TYPE,
                DocumentsContract.Document.COLUMN_SIZE,
                DocumentsContract.Document.COLUMN_LAST_MODIFIED
            )
            try {
                resolver.query(childrenUri, projection, null, null, null)?.use { cursor ->
                    val idCol = cursor.getColumnIndexOrThrow(DocumentsContract.Document.COLUMN_DOCUMENT_ID)
                    val nameCol = cursor.getColumnIndexOrThrow(DocumentsContract.Document.COLUMN_DISPLAY_NAME)
                    val mimeCol = cursor.getColumnIndexOrThrow(DocumentsContract.Document.COLUMN_MIME_TYPE)
                    val sizeCol = cursor.getColumnIndexOrThrow(DocumentsContract.Document.COLUMN_SIZE)
                    val modCol = cursor.getColumnIndexOrThrow(DocumentsContract.Document.COLUMN_LAST_MODIFIED)

                    while (cursor.moveToNext()) {
                        val docId = cursor.getString(idCol) ?: continue
                        val name = cursor.getString(nameCol) ?: docId.substringAfterLast('/')
                        val mime = cursor.getString(mimeCol) ?: guessMimeType(name)
                        val size = if (cursor.isNull(sizeCol)) 0L else cursor.getLong(sizeCol)
                        val lastMod = if (cursor.isNull(modCol)) System.currentTimeMillis() else cursor.getLong(modCol)
                        val relPath = if (prefix.isEmpty()) name else "$prefix/$name"
                        val docUri = DocumentsContract.buildDocumentUriUsingTree(treeUri, docId)
                        val docUriStr = docUri.toString()

                        if (mime == DocumentsContract.Document.MIME_TYPE_DIR) {
                            results.add(
                                ScannedFileItem(
                                    relativePath = relPath,
                                    fileName = name,
                                    mimeType = FOLDER_MIME_TYPE,
                                    sizeBytes = 0L,
                                    lastModifiedEpochMs = lastMod,
                                    sha256Hash = "DIR_${relPath.hashCode()}",
                                    localUriOrPath = docUriStr,
                                    contentPreview = "$FOLDER_PAYLOAD_PREFIX$relPath",
                                    isDirectory = true,
                                    rawBytes = ByteArray(0)
                                )
                            )
                            if (includeSubfolders) {
                                traverse(docId, relPath)
                            }
                        } else {
                            val cached = fileHashCache[docUriStr]
                            if (cached != null && cached.sizeBytes == size && cached.lastModifiedEpochMs == lastMod && cached.sha256Hash.isNotBlank()) {
                                results.add(
                                    ScannedFileItem(
                                        relativePath = relPath,
                                        fileName = name,
                                        mimeType = mime,
                                        sizeBytes = size,
                                        lastModifiedEpochMs = lastMod,
                                        sha256Hash = cached.sha256Hash,
                                        localUriOrPath = docUriStr,
                                        contentPreview = cached.contentPreview,
                                        isDirectory = false,
                                        rawBytes = ByteArray(0)
                                    )
                                )
                            } else {
                                val (sha, previewSlice) = try {
                                    resolver.openInputStream(docUri)?.use { stream ->
                                        computeStreamingSha256AndPreview(stream)
                                    } ?: (computeSha256(ByteArray(0)) to ByteArray(0))
                                } catch (_: Exception) {
                                    computeSha256(ByteArray(0)) to ByteArray(0)
                                }
                                val encodedPayload = encodePayloadEnvelope(bytes = previewSlice)
                                fileHashCache[docUriStr] = CachedHashEntry(
                                    sizeBytes = size,
                                    lastModifiedEpochMs = lastMod,
                                    sha256Hash = sha,
                                    contentPreview = encodedPayload
                                )
                                results.add(
                                    ScannedFileItem(
                                        relativePath = relPath,
                                        fileName = name,
                                        mimeType = mime,
                                        sizeBytes = size,
                                        lastModifiedEpochMs = lastMod,
                                        sha256Hash = sha,
                                        localUriOrPath = docUriStr,
                                        contentPreview = encodedPayload,
                                        isDirectory = false,
                                        rawBytes = ByteArray(0)
                                    )
                                )
                            }
                        }
                    }
                }
            } catch (e: Exception) {
                Log.w("FileEngine", "Failed scanning SAF tree $treeUri: ${e.message}")
            }
        }

        traverse(rootDocId, "")
        return results
    }

    /**
     * Writes a folder or file (binary or text) to the EXACT same canonical path on the device
     * (e.g., /storage/emulated/0/spice/subfolder and /storage/emulated/0/spice/save1.dat).
     */
    suspend fun writeLocalFileOrDirectory(
        pairLocalUriOrPath: String,
        relativePath: String,
        fileName: String,
        mimeType: String,
        rawBytes: ByteArray,
        targetLastModifiedEpochMs: Long
    ): ScannedFileItem? = withContext(Dispatchers.IO) {
        val canonicalBase = resolveToCanonicalStoragePath(pairLocalUriOrPath)
        val rootDir = File(canonicalBase)
        val isDir = mimeType == FOLDER_MIME_TYPE
        val cleanRelPath = relativePath.trimStart('/').ifBlank { fileName }

        try {
            if (!rootDir.exists()) {
                rootDir.mkdirs()
            }
            val targetFile = File(rootDir, cleanRelPath)

            if (isDir) {
                if (targetFile.exists() || targetFile.mkdirs()) {
                    try {
                        targetFile.setLastModified(targetLastModifiedEpochMs)
                    } catch (_: Exception) {
                    }
                    return@withContext ScannedFileItem(
                        relativePath = cleanRelPath,
                        fileName = fileName,
                        mimeType = FOLDER_MIME_TYPE,
                        sizeBytes = 0L,
                        lastModifiedEpochMs = targetLastModifiedEpochMs,
                        sha256Hash = "DIR_${cleanRelPath.hashCode()}",
                        localUriOrPath = targetFile.absolutePath,
                        contentPreview = "$FOLDER_PAYLOAD_PREFIX$cleanRelPath",
                        isDirectory = true,
                        rawBytes = ByteArray(0)
                    )
                }
            } else {
                targetFile.parentFile?.mkdirs()
                try {
                    targetFile.writeBytes(rawBytes)
                } catch (_: Exception) {
                    // On Android 11+ FUSE, overwriting an existing file created by another app (e.g. text editor)
                    // can throw EACCES unless the existing file is deleted first before creating the replacement.
                    if (targetFile.exists()) {
                        targetFile.delete()
                    }
                    targetFile.writeBytes(rawBytes)
                }
                try {
                    targetFile.setLastModified(targetLastModifiedEpochMs)
                } catch (_: Exception) {
                }
                cleanupLocalNumberedDuplicatesForBaseFile(targetFile)
                val scanned = scanLocalFile(targetFile, rootDir)
                return@withContext if (targetLastModifiedEpochMs > 0L) {
                    scanned.copy(lastModifiedEpochMs = targetLastModifiedEpochMs)
                } else {
                    scanned
                }
            }
        } catch (directError: Exception) {
            Log.w("FileEngine", "Direct File write to $canonicalBase/$cleanRelPath failed (${directError.message}), trying SAF/fallback")
        }

        // 2. If a SAF DocumentTree URI was granted for this path (e.g., Android/data/<package>), write via DocumentsContract
        val safTreeUri = if (pairLocalUriOrPath.startsWith("content://")) {
            Uri.parse(pairLocalUriOrPath)
        } else {
            getRememberedSafTreeUriForPath(canonicalBase)
        }
        if (safTreeUri != null) {
            val safWritten = writeViaSafDocumentTree(
                treeUri = safTreeUri,
                canonicalBase = canonicalBase,
                cleanRelPath = cleanRelPath,
                fileName = fileName,
                mimeType = mimeType,
                isDir = isDir,
                rawBytes = rawBytes,
                targetLastModifiedEpochMs = targetLastModifiedEpochMs
            )
            if (safWritten != null) return@withContext safWritten
        }

        // 3. Fallback to app external files or internal workspace if user hasn't toggled All Files Access yet
        try {
            val relRoot = extractRelativeStoragePath(canonicalBase)
            val fallbackRoot = File(
                appContext.getExternalFilesDir(null) ?: getWorkspaceRootDir(),
                relRoot
            )
            fallbackRoot.mkdirs()
            val targetFile = File(fallbackRoot, cleanRelPath)
            if (isDir) {
                targetFile.mkdirs()
                return@withContext ScannedFileItem(
                    relativePath = cleanRelPath,
                    fileName = fileName,
                    mimeType = FOLDER_MIME_TYPE,
                    sizeBytes = 0L,
                    lastModifiedEpochMs = targetLastModifiedEpochMs,
                    sha256Hash = "DIR_${cleanRelPath.hashCode()}",
                    localUriOrPath = targetFile.absolutePath,
                    contentPreview = "$FOLDER_PAYLOAD_PREFIX$cleanRelPath",
                    isDirectory = true,
                    rawBytes = ByteArray(0)
                )
            } else {
                targetFile.parentFile?.mkdirs()
                if (targetFile.exists()) {
                    targetFile.delete()
                }
                targetFile.writeBytes(rawBytes)
                try {
                    targetFile.setLastModified(targetLastModifiedEpochMs)
                } catch (_: Exception) {
                }
                val scanned = scanLocalFile(targetFile, fallbackRoot)
                return@withContext if (targetLastModifiedEpochMs > 0L) {
                    scanned.copy(lastModifiedEpochMs = targetLastModifiedEpochMs)
                } else {
                    scanned
                }
            }
        } catch (e2: Exception) {
            Log.e("FileEngine", "Fallback write also failed for $relativePath", e2)
            return@withContext null
        }
    }

    /**
     * Streams an incoming HTTP `InputStream` directly to the target local file on disk (or SAF tree)
     * in 64 KB chunks so files of any size (hundreds of megabytes or gigabytes) can be downloaded
     * from FileJump without loading the entire file into RAM.
     */
    suspend fun writeLocalStreamToFile(
        pairLocalUriOrPath: String,
        relativePath: String,
        fileName: String,
        mimeType: String,
        inputStream: java.io.InputStream,
        targetLastModifiedEpochMs: Long,
        onProgressBytes: ((Long) -> Unit)? = null
    ): ScannedFileItem? = withContext(Dispatchers.IO) {
        val canonicalBase = resolveToCanonicalStoragePath(pairLocalUriOrPath)
        val rootDir = File(canonicalBase)
        val cleanRelPath = relativePath.trimStart('/').ifBlank { fileName }
        val buffer = ByteArray(64 * 1024)

        try {
            if (!rootDir.exists()) {
                rootDir.mkdirs()
            }
            val targetFile = File(rootDir, cleanRelPath)
            targetFile.parentFile?.mkdirs()

            fun copyStreamToTargetFile(file: File): Pair<Long, Pair<String, ByteArray>> {
                val digest = MessageDigest.getInstance("SHA-256")
                val previewOut = java.io.ByteArrayOutputStream(512)
                var writtenBytes = 0L
                var lastReportedBytes = 0L

                file.outputStream().use { out ->
                    while (true) {
                        val read = inputStream.read(buffer)
                        if (read <= 0) break
                        out.write(buffer, 0, read)
                        digest.update(buffer, 0, read)
                        if (previewOut.size() < 512) {
                            val toCopy = minOf(read, 512 - previewOut.size())
                            previewOut.write(buffer, 0, toCopy)
                        }
                        writtenBytes += read
                        if (onProgressBytes != null && (writtenBytes - lastReportedBytes >= 131_072L)) {
                            lastReportedBytes = writtenBytes
                            onProgressBytes(writtenBytes)
                        }
                    }
                    out.flush()
                }
                onProgressBytes?.invoke(writtenBytes)
                val sha = digest.digest().joinToString("") { "%02x".format(it) }
                return writtenBytes to (sha to previewOut.toByteArray())
            }

            val (writtenBytes, shaAndPreview) = try {
                copyStreamToTargetFile(targetFile)
            } catch (_: Exception) {
                if (targetFile.exists()) {
                    targetFile.delete()
                }
                copyStreamToTargetFile(targetFile)
            }
            try {
                targetFile.setLastModified(targetLastModifiedEpochMs)
            } catch (_: Exception) {
            }
            cleanupLocalNumberedDuplicatesForBaseFile(targetFile)

            val actualLastMod = if (targetLastModifiedEpochMs > 0L) targetLastModifiedEpochMs else targetFile.lastModified()
            val encodedPreview = encodePayloadEnvelope(shaAndPreview.second)
            fileHashCache[targetFile.absolutePath] = CachedHashEntry(
                sizeBytes = writtenBytes,
                lastModifiedEpochMs = actualLastMod,
                sha256Hash = shaAndPreview.first,
                contentPreview = encodedPreview
            )
            return@withContext ScannedFileItem(
                relativePath = cleanRelPath,
                fileName = targetFile.name,
                mimeType = mimeType.ifBlank { guessMimeType(targetFile.name) },
                sizeBytes = writtenBytes,
                lastModifiedEpochMs = actualLastMod,
                sha256Hash = shaAndPreview.first,
                localUriOrPath = targetFile.absolutePath,
                contentPreview = encodedPreview,
                isDirectory = false,
                rawBytes = ByteArray(0)
            )
        } catch (directError: Exception) {
            Log.w("FileEngine", "Direct stream write to $canonicalBase/$cleanRelPath failed (${directError.message}), trying SAF/fallback")
        }

        // If direct write failed (e.g., restricted Android/data on Android 11+), write via SAF DocumentTree
        val safTreeUri = if (pairLocalUriOrPath.startsWith("content://")) {
            Uri.parse(pairLocalUriOrPath)
        } else {
            getRememberedSafTreeUriForPath(canonicalBase)
        }
        if (safTreeUri != null) {
            try {
                val resolver = appContext.contentResolver
                var currentDocId = DocumentsContract.getTreeDocumentId(safTreeUri)
                val segments = cleanRelPath.split("/").filter { it.isNotBlank() }
                if (segments.isNotEmpty()) {
                    for (folderName in segments.dropLast(1)) {
                        val existingChildId = findSafChildDocId(safTreeUri, currentDocId, folderName)
                        currentDocId = if (existingChildId != null) {
                            existingChildId
                        } else {
                            val parentDocUri = DocumentsContract.buildDocumentUriUsingTree(safTreeUri, currentDocId)
                            val createdDirUri = DocumentsContract.createDocument(
                                resolver,
                                parentDocUri,
                                DocumentsContract.Document.MIME_TYPE_DIR,
                                folderName
                            ) ?: break
                            DocumentsContract.getDocumentId(createdDirUri)
                        }
                    }
                    val leafName = segments.last()
                    val parentDocUri = DocumentsContract.buildDocumentUriUsingTree(safTreeUri, currentDocId)
                    val existingFileId = findSafChildDocId(safTreeUri, currentDocId, leafName)
                    if (existingFileId != null) {
                        val existingUri = DocumentsContract.buildDocumentUriUsingTree(safTreeUri, existingFileId)
                        try {
                            DocumentsContract.deleteDocument(resolver, existingUri)
                        } catch (_: Exception) {
                        }
                    }
                    val createdFileUri = DocumentsContract.createDocument(resolver, parentDocUri, mimeType, leafName)
                    if (createdFileUri != null) {
                        val digest = MessageDigest.getInstance("SHA-256")
                        val previewOut = java.io.ByteArrayOutputStream(512)
                        var totalBytes = 0L
                        var lastReportedBytes = 0L
                        resolver.openOutputStream(createdFileUri, "wt")?.use { out ->
                            while (true) {
                                val read = inputStream.read(buffer)
                                if (read <= 0) break
                                out.write(buffer, 0, read)
                                digest.update(buffer, 0, read)
                                if (previewOut.size() < 512) {
                                    val toCopy = minOf(read, 512 - previewOut.size())
                                    previewOut.write(buffer, 0, toCopy)
                                }
                                totalBytes += read
                                if (onProgressBytes != null && (totalBytes - lastReportedBytes >= 131_072L)) {
                                    lastReportedBytes = totalBytes
                                    onProgressBytes(totalBytes)
                                }
                            }
                            out.flush()
                        }
                        onProgressBytes?.invoke(totalBytes)
                        val sha = digest.digest().joinToString("") { "%02x".format(it) }
                        return@withContext ScannedFileItem(
                            relativePath = cleanRelPath,
                            fileName = fileName,
                            mimeType = mimeType,
                            sizeBytes = totalBytes,
                            lastModifiedEpochMs = targetLastModifiedEpochMs,
                            sha256Hash = sha,
                            localUriOrPath = "$canonicalBase/$cleanRelPath",
                            contentPreview = encodePayloadEnvelope(previewOut.toByteArray()),
                            isDirectory = false,
                            rawBytes = ByteArray(0)
                        )
                    }
                }
            } catch (e: Exception) {
                Log.w("FileEngine", "SAF stream write failed for $cleanRelPath: ${e.message}")
            }
        }
        return@withContext null
    }

    /**
     * Removes any stale `base (1).ext` numbered duplicate files in the same local directory when
     * `base.ext` is written or updated.
     */
    private fun cleanupLocalNumberedDuplicatesForBaseFile(targetFile: File) {
        try {
            val parent = targetFile.parentFile ?: return
            val name = targetFile.name
            // Only clean up if targetFile itself is NOT a numbered name
            val numberedRegex = Regex("""^(.+?)\s*\(\d+\)(\.[^.]+)?$""")
            if (numberedRegex.matches(name)) return

            val dotIdx = name.lastIndexOf('.')
            val basePart = if (dotIdx > 0) name.substring(0, dotIdx) else name
            val extPart = if (dotIdx > 0) name.substring(dotIdx) else ""
            val dupPattern = Regex(
                "^" + Regex.escape(basePart) + """\s*\(\d+\)""" + Regex.escape(extPart) + "$",
                RegexOption.IGNORE_CASE
            )
            parent.listFiles()?.forEach { sibling ->
                if (sibling.isFile && sibling.name != name && dupPattern.matches(sibling.name)) {
                    sibling.delete()
                }
            }
        } catch (_: Exception) {
        }
    }

    private fun writeViaSafDocumentTree(
        treeUri: Uri,
        canonicalBase: String,
        cleanRelPath: String,
        fileName: String,
        mimeType: String,
        isDir: Boolean,
        rawBytes: ByteArray,
        targetLastModifiedEpochMs: Long
    ): ScannedFileItem? {
        return try {
            val resolver = appContext.contentResolver
            var currentDocId = DocumentsContract.getTreeDocumentId(treeUri)
            val segments = cleanRelPath.split("/").filter { it.isNotBlank() }
            if (segments.isEmpty()) return null

            val folderSegments = if (isDir) segments else segments.dropLast(1)
            for (folderName in folderSegments) {
                val existingChildId = findSafChildDocId(treeUri, currentDocId, folderName)
                currentDocId = if (existingChildId != null) {
                    existingChildId
                } else {
                    val parentDocUri = DocumentsContract.buildDocumentUriUsingTree(treeUri, currentDocId)
                    val createdDirUri = DocumentsContract.createDocument(
                        resolver,
                        parentDocUri,
                        DocumentsContract.Document.MIME_TYPE_DIR,
                        folderName
                    ) ?: return null
                    DocumentsContract.getDocumentId(createdDirUri)
                }
            }

            if (isDir) {
                return ScannedFileItem(
                    relativePath = cleanRelPath,
                    fileName = fileName,
                    mimeType = FOLDER_MIME_TYPE,
                    sizeBytes = 0L,
                    lastModifiedEpochMs = targetLastModifiedEpochMs,
                    sha256Hash = "DIR_${cleanRelPath.hashCode()}",
                    localUriOrPath = "$canonicalBase/$cleanRelPath",
                    contentPreview = "$FOLDER_PAYLOAD_PREFIX$cleanRelPath",
                    isDirectory = true,
                    rawBytes = ByteArray(0)
                )
            }

            val leafName = segments.last()
            val parentDocUri = DocumentsContract.buildDocumentUriUsingTree(treeUri, currentDocId)
            val existingFileId = findSafChildDocId(treeUri, currentDocId, leafName)
            var wroteSuccessfully = false

            if (existingFileId != null) {
                val existingUri = DocumentsContract.buildDocumentUriUsingTree(treeUri, existingFileId)
                try {
                    resolver.openOutputStream(existingUri, "wt")?.use { out ->
                        out.write(rawBytes)
                        wroteSuccessfully = true
                    }
                } catch (_: Exception) {
                }
                if (!wroteSuccessfully) {
                    // Delete the existing document before creating a new one so SAF never renames to "name (1).ext"
                    try {
                        DocumentsContract.deleteDocument(resolver, existingUri)
                    } catch (_: Exception) {
                    }
                }
            }

            if (!wroteSuccessfully) {
                val createdFileUri = DocumentsContract.createDocument(resolver, parentDocUri, mimeType, leafName)
                    ?: return null
                resolver.openOutputStream(createdFileUri, "wt")?.use { out ->
                    out.write(rawBytes)
                }
            }

            ScannedFileItem(
                relativePath = cleanRelPath,
                fileName = fileName,
                mimeType = mimeType,
                sizeBytes = rawBytes.size.toLong(),
                lastModifiedEpochMs = targetLastModifiedEpochMs,
                sha256Hash = computeSha256(rawBytes),
                localUriOrPath = "$canonicalBase/$cleanRelPath",
                contentPreview = encodePayloadEnvelope(rawBytes),
                isDirectory = false,
                rawBytes = rawBytes
            )
        } catch (e: Exception) {
            Log.w("FileEngine", "SAF tree write failed for $cleanRelPath: ${e.message}")
            null
        }
    }

    private fun findSafChildDocId(treeUri: Uri, parentDocId: String, targetName: String): String? {
        val resolver = appContext.contentResolver
        val childrenUri = DocumentsContract.buildChildDocumentsUriUsingTree(treeUri, parentDocId)
        val projection = arrayOf(
            DocumentsContract.Document.COLUMN_DOCUMENT_ID,
            DocumentsContract.Document.COLUMN_DISPLAY_NAME
        )
        try {
            resolver.query(childrenUri, projection, null, null, null)?.use { cursor ->
                val idCol = cursor.getColumnIndexOrThrow(DocumentsContract.Document.COLUMN_DOCUMENT_ID)
                val nameCol = cursor.getColumnIndexOrThrow(DocumentsContract.Document.COLUMN_DISPLAY_NAME)
                while (cursor.moveToNext()) {
                    val name = cursor.getString(nameCol) ?: continue
                    if (name.equals(targetName, ignoreCase = true)) {
                        return cursor.getString(idCol)
                    }
                }
            }
        } catch (_: Exception) {
        }
        return null
    }

    /**
     * Convenience wrapper for writing text edits from the in-app File Editor.
     */
    suspend fun writeLocalFileContent(
        pairLocalUri: String,
        relativePath: String,
        fileName: String,
        content: String,
        targetLastModifiedEpochMs: Long
    ): ScannedFileItem? {
        return writeLocalFileOrDirectory(
            pairLocalUriOrPath = pairLocalUri,
            relativePath = relativePath,
            fileName = fileName,
            mimeType = guessMimeType(fileName),
            rawBytes = content.toByteArray(Charsets.UTF_8),
            targetLastModifiedEpochMs = targetLastModifiedEpochMs
        )
    }

    /**
     * Encodes a FileJump file ID (`FJ_V1:<fileJumpId>|<previewOrInlineB64>`) when FileJump is used
     * as the primary binary storage backend.
     */
    fun encodeFileJumpEnvelope(fileJumpId: String, bytes: ByteArray): String {
        val slice = if (bytes.size <= 64_000) bytes else bytes.copyOfRange(0, 2048)
        val b64 = Base64.encodeToString(slice, Base64.NO_WRAP)
        return "$FILEJUMP_PAYLOAD_PREFIX$fileJumpId|$b64"
    }

    fun extractFileJumpId(contentPreview: String): String {
        if (!contentPreview.startsWith(FILEJUMP_PAYLOAD_PREFIX)) return ""
        return contentPreview.removePrefix(FILEJUMP_PAYLOAD_PREFIX).substringBefore('|', "").trim()
    }

    /**
     * Encodes raw binary bytes into either:
     * - An inline Base64 envelope (if <= 450 KB) for single-document Firestore sync, OR
     * - A multi-chunk envelope header (`CHUNKED_V1:<totalChunks>|<previewB64>`) when > 450 KB
     *   (the chunks themselves are stored in `/users/{userId}/file_chunks`).
     */
    fun encodePayloadEnvelope(bytes: ByteArray): String {
        return if (bytes.size <= MAX_INLINE_BINARY_BYTES) {
            val b64 = Base64.encodeToString(bytes, Base64.NO_WRAP)
            "$BINARY_PAYLOAD_PREFIX|$b64"
        } else {
            val chunkCount = (bytes.size + MAX_INLINE_BINARY_BYTES - 1) / MAX_INLINE_BINARY_BYTES
            val previewSlice = bytes.copyOfRange(0, minOf(bytes.size, 1024))
            val previewB64 = Base64.encodeToString(previewSlice, Base64.NO_WRAP)
            "$CHUNKED_PAYLOAD_PREFIX$chunkCount|$previewB64"
        }
    }

    fun isChunkedEnvelope(contentPreview: String): Boolean {
        return contentPreview.startsWith(CHUNKED_PAYLOAD_PREFIX)
    }

    fun extractChunkCount(contentPreview: String): Int {
        if (!isChunkedEnvelope(contentPreview)) return 0
        val countStr = contentPreview.removePrefix(CHUNKED_PAYLOAD_PREFIX).substringBefore('|', "0")
        return countStr.toIntOrNull()?.coerceIn(1, 500) ?: 0
    }

    fun splitBytesIntoBase64Chunks(bytes: ByteArray): List<String> {
        if (bytes.isEmpty()) return listOf(Base64.encodeToString(ByteArray(0), Base64.NO_WRAP))
        val chunks = mutableListOf<String>()
        var offset = 0
        while (offset < bytes.size) {
            val end = minOf(offset + MAX_INLINE_BINARY_BYTES, bytes.size)
            val slice = bytes.copyOfRange(offset, end)
            chunks.add(Base64.encodeToString(slice, Base64.NO_WRAP))
            offset = end
        }
        return chunks
    }

    fun reassembleBase64Chunks(base64Chunks: List<String>): ByteArray {
        val out = java.io.ByteArrayOutputStream()
        for (chunkB64 in base64Chunks) {
            val decoded = try {
                Base64.decode(chunkB64, Base64.DEFAULT)
            } catch (_: Exception) {
                ByteArray(0)
            }
            out.write(decoded)
        }
        return out.toByteArray()
    }

    /**
     * Decodes raw binary bytes from an inline payload envelope (or plain text if legacy).
     */
    fun decodeRawBytesFromEnvelope(contentPreview: String): ByteArray {
        if (contentPreview.startsWith(FOLDER_PAYLOAD_PREFIX)) return ByteArray(0)
        if (contentPreview.startsWith(FILEJUMP_PAYLOAD_PREFIX)) {
            val b64 = contentPreview.removePrefix(FILEJUMP_PAYLOAD_PREFIX).substringAfter('|', "")
            return try {
                Base64.decode(b64, Base64.DEFAULT)
            } catch (_: Exception) {
                ByteArray(0)
            }
        }
        if (contentPreview.startsWith(CHUNKED_PAYLOAD_PREFIX)) {
            val b64 = contentPreview.removePrefix(CHUNKED_PAYLOAD_PREFIX).substringAfter('|', "")
            return try {
                Base64.decode(b64, Base64.DEFAULT)
            } catch (_: Exception) {
                ByteArray(0)
            }
        }
        if (contentPreview.startsWith(BINARY_PAYLOAD_PREFIX)) {
            val b64 = contentPreview.removePrefix(BINARY_PAYLOAD_PREFIX).substringAfter('|', "")
            return try {
                Base64.decode(b64, Base64.DEFAULT)
            } catch (_: Exception) {
                ByteArray(0)
            }
        }
        return contentPreview.toByteArray(Charsets.UTF_8)
    }

    /**
     * Formats a human-readable text preview from a payload envelope for UI display.
     */
    fun formatReadablePreview(fileName: String, mimeType: String, contentPreview: String): String {
        if (mimeType == FOLDER_MIME_TYPE || contentPreview.startsWith(FOLDER_PAYLOAD_PREFIX)) {
            return "[Directory / Subfolder]"
        }
        val fileJumpId = extractFileJumpId(contentPreview)
        val storagePrefix = when {
            fileJumpId.isNotBlank() -> "[FileJump /SageSaveSync • File #$fileJumpId] "
            isChunkedEnvelope(contentPreview) -> "[Firebase Multi-Chunk • ${extractChunkCount(contentPreview)} chunks] "
            else -> ""
        }
        val bytes = decodeRawBytesFromEnvelope(contentPreview)
        if (bytes.isEmpty()) return "${storagePrefix}[Empty file • 0 bytes]"
        val isText = bytes.take(256).none { it == 0.toByte() }
        return if (isText) {
            storagePrefix + String(bytes, 0, minOf(bytes.size, 500), Charsets.UTF_8)
        } else {
            "${storagePrefix}[Binary Data / Game Save • ${bytes.size} bytes preview]"
        }
    }

    fun computeSha256(bytes: ByteArray): String {
        val digest = MessageDigest.getInstance("SHA-256")
        val hashBytes = digest.digest(bytes)
        return hashBytes.joinToString("") { "%02x".format(it) }
    }

    fun guessMimeType(fileName: String): String {
        val lower = fileName.lowercase()
        return when {
            lower.endsWith(".md") -> "text/markdown"
            lower.endsWith(".txt") || lower.endsWith(".log") -> "text/plain"
            lower.endsWith(".json") -> "application/json"
            lower.endsWith(".csv") -> "text/csv"
            lower.endsWith(".xml") -> "application/xml"
            lower.endsWith(".jpg") || lower.endsWith(".jpeg") -> "image/jpeg"
            lower.endsWith(".png") -> "image/png"
            lower.endsWith(".pdf") -> "application/pdf"
            lower.endsWith(".zip") -> "application/zip"
            else -> "application/octet-stream"
        }
    }

    fun resolveLocalIpv4Address(): String {
        return try {
            val interfaces = NetworkInterface.getNetworkInterfaces()?.toList().orEmpty()
            for (intf in interfaces) {
                if (!intf.isUp || intf.isLoopback) continue
                for (addr in intf.inetAddresses.toList()) {
                    if (!addr.isLoopbackAddress && addr is Inet4Address) {
                        val host = addr.hostAddress ?: continue
                        if (host.startsWith("192.168.") || host.startsWith("10.") || host.startsWith("172.")) {
                            return host
                        }
                    }
                }
            }
            "192.168.49.1"
        } catch (_: Exception) {
            "192.168.49.1"
        }
    }

    // --- WI-FI DIRECT (P2P) & TCP SOCKET TRANSFER ENGINE ---

    @SuppressLint("MissingPermission")
    fun initializeWifiDirect() {
        val manager = wifiP2pManager ?: run {
            _wifiState.value = _wifiState.value.copy(
                connectionStatus = "Wi-Fi Direct hardware service unavailable; LAN & Google Drive sync active"
            )
            return
        }
        if (wifiP2pChannel == null) {
            wifiP2pChannel = manager.initialize(appContext, Looper.getMainLooper(), null)
        }
        if (p2pReceiver == null) {
            val filter = IntentFilter().apply {
                addAction(WifiP2pManager.WIFI_P2P_STATE_CHANGED_ACTION)
                addAction(WifiP2pManager.WIFI_P2P_PEERS_CHANGED_ACTION)
                addAction(WifiP2pManager.WIFI_P2P_CONNECTION_CHANGED_ACTION)
                addAction(WifiP2pManager.WIFI_P2P_THIS_DEVICE_CHANGED_ACTION)
            }
            val receiver = object : BroadcastReceiver() {
                override fun onReceive(ctx: Context?, intent: Intent?) {
                    val action = intent?.action ?: return
                    when (action) {
                        WifiP2pManager.WIFI_P2P_STATE_CHANGED_ACTION -> {
                            val state = intent.getIntExtra(WifiP2pManager.EXTRA_WIFI_STATE, -1)
                            val enabled = state == WifiP2pManager.WIFI_P2P_STATE_ENABLED
                            _wifiState.value = _wifiState.value.copy(
                                isWifiP2pEnabled = enabled,
                                localIpAddress = resolveLocalIpv4Address(),
                                connectionStatus = if (enabled) {
                                    "Wi-Fi Direct active • Ready to scan peers"
                                } else {
                                    "Wi-Fi Direct off • LAN Socket & Google Drive Sync active"
                                }
                            )
                        }
                        WifiP2pManager.WIFI_P2P_PEERS_CHANGED_ACTION -> {
                            val ch = wifiP2pChannel ?: return
                            manager.requestPeers(ch) { peerList ->
                                val mapped = peerList.deviceList.map { device ->
                                    WifiDirectPeerUi(
                                        deviceName = device.deviceName.ifBlank { "Android Peer" },
                                        deviceAddress = device.deviceAddress,
                                        statusText = mapP2pDeviceStatus(device.status),
                                        isGroupOwner = device.isGroupOwner
                                    )
                                }
                                _wifiState.value = _wifiState.value.copy(
                                    peers = mapped,
                                    connectionStatus = "Discovered ${mapped.size} Wi-Fi Direct peer(s)"
                                )
                            }
                        }
                        WifiP2pManager.WIFI_P2P_CONNECTION_CHANGED_ACTION -> {
                            val ch = wifiP2pChannel ?: return
                            manager.requestConnectionInfo(ch) { info: WifiP2pInfo? ->
                                if (info != null && info.groupFormed) {
                                    val ownerIp = info.groupOwnerAddress?.hostAddress
                                    _wifiState.value = _wifiState.value.copy(
                                        isConnected = true,
                                        groupOwnerIp = ownerIp,
                                        localIpAddress = resolveLocalIpv4Address(),
                                        connectionStatus = if (info.isGroupOwner) {
                                            "Connected as Wi-Fi Direct Group Owner ($ownerIp)"
                                        } else {
                                            "Connected to Wi-Fi Direct Group Owner at $ownerIp"
                                        }
                                    )
                                }
                            }
                        }
                    }
                }
            }
            p2pReceiver = receiver
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
                appContext.registerReceiver(receiver, filter, Context.RECEIVER_NOT_EXPORTED)
            } else {
                appContext.registerReceiver(receiver, filter)
            }
        }
    }

    @SuppressLint("MissingPermission")
    fun startPeerDiscovery(onResult: (Boolean, String) -> Unit) {
        initializeWifiDirect()
        val manager = wifiP2pManager
        val channel = wifiP2pChannel
        if (manager == null || channel == null) {
            _wifiState.value = _wifiState.value.copy(
                localIpAddress = resolveLocalIpv4Address(),
                connectionStatus = "LAN TCP P2P active on ${_wifiState.value.localIpAddress}:8988"
            )
            onResult(false, "Wi-Fi P2P service unavailable; LAN TCP socket & Google Drive sync ready.")
            return
        }
        _wifiState.value = _wifiState.value.copy(
            isDiscovering = true,
            connectionStatus = "Scanning for nearby Wi-Fi Direct devices..."
        )
        manager.discoverPeers(channel, object : WifiP2pManager.ActionListener {
            override fun onSuccess() {
                _wifiState.value = _wifiState.value.copy(
                    isDiscovering = true,
                    localIpAddress = resolveLocalIpv4Address(),
                    connectionStatus = "Wi-Fi Direct discovery active • Listening for peers"
                )
                onResult(true, "Wi-Fi Direct peer discovery started.")
            }

            override fun onFailure(reasonCode: Int) {
                val reason = when (reasonCode) {
                    WifiP2pManager.P2P_UNSUPPORTED -> "P2P unsupported on radio"
                    WifiP2pManager.BUSY -> "Wi-Fi Direct busy"
                    else -> "Code $reasonCode"
                }
                _wifiState.value = _wifiState.value.copy(
                    isDiscovering = false,
                    localIpAddress = resolveLocalIpv4Address(),
                    connectionStatus = "Direct TCP Socket ready at ${resolveLocalIpv4Address()}:8988 ($reason)"
                )
                onResult(false, "Wi-Fi Direct radio returned: $reason. Direct IP Socket & Google Drive Sync active.")
            }
        })
    }

    @SuppressLint("MissingPermission")
    fun connectToPeer(peer: WifiDirectPeerUi, onResult: (Boolean, String) -> Unit) {
        val manager = wifiP2pManager
        val channel = wifiP2pChannel
        if (manager == null || channel == null) {
            onResult(false, "Wi-Fi Direct channel not initialized.")
            return
        }
        val config = WifiP2pConfig().apply {
            deviceAddress = peer.deviceAddress
        }
        manager.connect(channel, config, object : WifiP2pManager.ActionListener {
            override fun onSuccess() {
                _wifiState.value = _wifiState.value.copy(
                    connectionStatus = "Connecting to ${peer.deviceName} (${peer.deviceAddress})..."
                )
                onResult(true, "Wi-Fi Direct connection initiated with ${peer.deviceName}.")
            }

            override fun onFailure(reason: Int) {
                onResult(false, "Could not connect to ${peer.deviceName} (code $reason).")
            }
        })
    }

    suspend fun startP2pSocketServer(
        port: Int = 8988,
        onIncomingFilesReceived: suspend (
            peerDeviceName: String,
            pairName: String,
            files: List<ScannedFileItem>
        ) -> Int
    ) = withContext(Dispatchers.IO) {
        if (serverSocket != null && !serverSocket!!.isClosed) return@withContext
        try {
            val srv = ServerSocket()
            srv.reuseAddress = true
            srv.bind(InetSocketAddress(port))
            serverSocket = srv
            _wifiState.value = _wifiState.value.copy(
                isSocketServerRunning = true,
                socketPort = port,
                localIpAddress = resolveLocalIpv4Address(),
                connectionStatus = "P2P Sync Socket listening on ${resolveLocalIpv4Address()}:$port"
            )
            while (!srv.isClosed) {
                val client = try {
                    srv.accept()
                } catch (_: Exception) {
                    break
                }
                try {
                    client.use { socket ->
                        val reader = BufferedReader(InputStreamReader(socket.getInputStream(), Charsets.UTF_8))
                        val writer = PrintWriter(OutputStreamWriter(socket.getOutputStream(), Charsets.UTF_8), true)
                        val payloadLine = reader.readLine()
                        if (!payloadLine.isNullOrBlank()) {
                            val json = JSONObject(payloadLine)
                            val peerDevice = json.optString("deviceName", "Wi-Fi Direct Peer")
                            val pairName = json.optString("pairName", "P2P Sync")
                            val filesArray = json.optJSONArray("files") ?: JSONArray()
                            val incomingFiles = mutableListOf<ScannedFileItem>()
                            for (i in 0 until filesArray.length()) {
                                val fObj = filesArray.getJSONObject(i)
                                val preview = fObj.optString("contentPreview")
                                val mime = fObj.optString("mimeType", "application/octet-stream")
                                incomingFiles.add(
                                    ScannedFileItem(
                                        relativePath = fObj.optString("relativePath"),
                                        fileName = fObj.optString("fileName"),
                                        mimeType = mime,
                                        sizeBytes = fObj.optLong("sizeBytes", 0L),
                                        lastModifiedEpochMs = fObj.optLong("lastModifiedEpochMs", System.currentTimeMillis()),
                                        sha256Hash = fObj.optString("sha256Hash"),
                                        localUriOrPath = "p2p://$peerDevice/${fObj.optString("relativePath")}",
                                        contentPreview = preview,
                                        isDirectory = mime == FOLDER_MIME_TYPE,
                                        rawBytes = decodeRawBytesFromEnvelope(preview)
                                    )
                                )
                            }
                            val appliedCount = onIncomingFilesReceived(peerDevice, pairName, incomingFiles)
                            val response = JSONObject().apply {
                                put("status", "OK")
                                put("appliedFiles", appliedCount)
                                put("receiverDevice", currentDeviceName)
                            }
                            writer.println(response.toString())
                        }
                    }
                } catch (e: Exception) {
                    Log.w("WifiDirectEngine", "Error handling incoming P2P socket client: ${e.message}")
                }
            }
        } catch (e: Exception) {
            Log.w("WifiDirectEngine", "Failed starting P2P ServerSocket: ${e.message}")
            _wifiState.value = _wifiState.value.copy(
                isSocketServerRunning = false,
                connectionStatus = "Socket port $port busy: ${e.localizedMessage}"
            )
        }
    }

    suspend fun pushFilesOverDirectSocket(
        targetHostIp: String,
        targetPort: Int = 8988,
        pairName: String,
        files: List<ScannedFileItem>
    ): Result<String> = withContext(Dispatchers.IO) {
        try {
            val socket = Socket()
            socket.connect(InetSocketAddress(targetHostIp.trim(), targetPort), 4000)
            socket.use { s ->
                val writer = PrintWriter(OutputStreamWriter(s.getOutputStream(), Charsets.UTF_8), true)
                val reader = BufferedReader(InputStreamReader(s.getInputStream(), Charsets.UTF_8))

                val filesJson = JSONArray()
                files.forEach { file ->
                    filesJson.put(
                        JSONObject().apply {
                            put("relativePath", file.relativePath)
                            put("fileName", file.fileName)
                            put("mimeType", file.mimeType)
                            put("sizeBytes", file.sizeBytes)
                            put("lastModifiedEpochMs", file.lastModifiedEpochMs)
                            put("sha256Hash", file.sha256Hash)
                            put("contentPreview", file.contentPreview)
                        }
                    )
                }

                val envelope = JSONObject().apply {
                    put("deviceId", currentDeviceId)
                    put("deviceName", currentDeviceName)
                    put("pairName", pairName)
                    put("files", filesJson)
                }
                writer.println(envelope.toString())
                val ackLine = reader.readLine() ?: "{\"status\":\"OK\"}"
                val ackJson = JSONObject(ackLine)
                val receiverName = ackJson.optString("receiverDevice", targetHostIp)
                val applied = ackJson.optInt("appliedFiles", files.size)
                Result.success("Transferred ${files.size} item(s) to $receiverName ($applied updated via Keep-Most-Recent)")
            }
        } catch (e: Exception) {
            Result.failure(e)
        }
    }

    fun cleanup() {
        try {
            p2pReceiver?.let { appContext.unregisterReceiver(it) }
        } catch (_: Exception) {
        }
        p2pReceiver = null
        try {
            serverSocket?.close()
        } catch (_: Exception) {
        }
        serverSocket = null
    }

    private fun mapP2pDeviceStatus(status: Int): String = when (status) {
        WifiP2pDevice.AVAILABLE -> "Available"
        WifiP2pDevice.INVITED -> "Invited"
        WifiP2pDevice.CONNECTED -> "Connected"
        WifiP2pDevice.FAILED -> "Failed"
        WifiP2pDevice.UNAVAILABLE -> "Unavailable"
        else -> "Discovered"
    }

    companion object {
        const val FOLDER_MIME_TYPE = "application/vnd.google-apps.folder"
        const val FOLDER_PAYLOAD_PREFIX = "DIR_ENTRY:"
        const val BINARY_PAYLOAD_PREFIX = "B64:"
        const val CHUNKED_PAYLOAD_PREFIX = "CHUNKED_V1:"
        const val FILEJUMP_PAYLOAD_PREFIX = "FJ_V1:"
        const val MAX_INLINE_BINARY_BYTES = 450_000
        const val MAX_TOTAL_SYNC_FILE_BYTES = 25 * 1024 * 1024
    }
}
