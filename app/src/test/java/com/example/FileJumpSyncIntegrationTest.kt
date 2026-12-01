package com.example

import android.content.Context
import android.content.Intent
import android.os.Looper
import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.example.data.ConflictPolicy
import com.example.data.FileJumpClient
import com.example.data.LocalSyncDatabase
import com.example.data.SyncDirection
import com.example.data.SyncPair
import com.example.data.SyncTargetType
import com.example.data.WifiDirectAndFileEngine
import com.example.data.ZipArchiveEngine
import com.example.sync.SyncKeepAwakeService
import com.example.ui.SyncViewModel
import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.json.JSONArray
import org.json.JSONObject
import org.junit.After
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.Robolectric
import org.robolectric.RobolectricTestRunner
import org.robolectric.Shadows.shadowOf
import org.robolectric.annotation.Config
import java.io.File
import java.io.FileOutputStream
import java.net.InetSocketAddress
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.zip.ZipEntry
import java.util.zip.ZipOutputStream

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [36])
class FileJumpSyncIntegrationTest {

    private lateinit var context: Context
    private lateinit var dbA: LocalSyncDatabase
    private lateinit var dbB: LocalSyncDatabase
    private lateinit var tempRoot: File
    private lateinit var mockServer: FakeFileJumpServer

    @Before
    fun setUp() {
        context = ApplicationProvider.getApplicationContext()
        listOf(
            "sagesavesync_filejump_prefs",
            "sagesavesync_zip_baselines",
            "dev_a_fj_prefs",
            "dev_b_fj_prefs",
            "dev_a_zip_prefs",
            "dev_b_zip_prefs"
        ).forEach { name ->
            context.getSharedPreferences(name, Context.MODE_PRIVATE).edit().clear().commit()
        }
        dbA = Room.inMemoryDatabaseBuilder(context, LocalSyncDatabase::class.java)
            .allowMainThreadQueries()
            .build()
        dbB = Room.inMemoryDatabaseBuilder(context, LocalSyncDatabase::class.java)
            .allowMainThreadQueries()
            .build()
        tempRoot = File(context.cacheDir, "zip_sync_test_${System.nanoTime()}").apply { mkdirs() }
        mockServer = FakeFileJumpServer()
        // Pre-seed /SageSaveSync just like the user's live FileJump account and block ALL subfolder creation
        mockServer.folders[9155700] = FakeFileJumpServer.FolderRec(9155700, "SageSaveSync", null)
        mockServer.forbidNestedFolderCreation = true
        mockServer.start()
    }

    @After
    fun tearDown() {
        mockServer.stop()
        dbA.close()
        dbB.close()
        tempRoot.deleteRecursively()
    }

    private fun buildDeviceViewModel(
        db: LocalSyncDatabase,
        fjPrefs: String,
        zipPrefs: String
    ): SyncViewModel {
        val engine = WifiDirectAndFileEngine(context)
        val client = FileJumpClient(context, baseUrl = mockServer.baseUrl, prefsName = fjPrefs)
        val zipEngine = ZipArchiveEngine(context, engine, prefsName = zipPrefs)
        client.saveApiTokenLocally("test_valid_token_123456")
        return SyncViewModel(db.localSyncDao(), engine, client, zipEngine)
    }

    private suspend fun waitUntilSyncIdle(vm: SyncViewModel, timeoutMs: Long = 20_000L) {
        val start = System.currentTimeMillis()
        shadowOf(Looper.getMainLooper()).idle()
        var started = vm.transferProgress.value.isSyncing
        while (!started && System.currentTimeMillis() - start < 2_000L) {
            delay(25L)
            shadowOf(Looper.getMainLooper()).idle()
            started = vm.transferProgress.value.isSyncing || vm.bannerNotice.value != null
        }
        while (vm.transferProgress.value.isSyncing && System.currentTimeMillis() - start < timeoutMs) {
            delay(25L)
            shadowOf(Looper.getMainLooper()).idle()
        }
        repeat(5) {
            delay(25L)
            shadowOf(Looper.getMainLooper()).idle()
        }
    }

    @Test
    fun `zips multi-subfolder tree locally and uploads single zip inside SageSaveSync with ZERO subfolder calls and skips identical resync`() = runBlocking {
        val vmA = buildDeviceViewModel(dbA, "dev_a_fj_prefs", "dev_a_zip_prefs")

        val localDir = File(tempRoot, "devA/WindWakerHD Plus").apply { mkdirs() }
        val saveDir = File(localDir, "save").apply { mkdirs() }
        val save1Dir = File(localDir, "save1").apply { mkdirs() }
        val statesDir = File(localDir, "states").apply { mkdirs() }
        val userDir = File(localDir, "user").apply { mkdirs() }
        val emptyCacheDir = File(localDir, "empty_cache").apply { mkdirs() }
        assertTrue(emptyCacheDir.exists())

        File(localDir, "game.ini").writeText("WW_HD_CONFIG_V1")
        File(saveDir, "slot1.gci").writeBytes("ZELDA_SAVE_SLOT_1".toByteArray())
        val bigBinary = ByteArray(250_000) { (it % 251).toByte() }
        File(save1Dir, "world_data.bin").writeBytes(bigBinary)
        File(statesDir, "quickstate.sav").writeBytes("QUICKSTATE_01".toByteArray())
        File(userDir, "controller.cfg").writeText("PAD=PRO")

        val pairId = vmA.fileEngine.buildCanonicalPairId("WindWakerHD Plus")
        val pairA = SyncPair(
            id = pairId,
            name = "WindWakerHD Plus",
            localUri = localDir.absolutePath,
            targetType = SyncTargetType.CLOUD.name,
            conflictPolicy = ConflictPolicy.KEEP_MOST_RECENT.name,
            syncDirection = SyncDirection.TWO_WAY.name,
            autoSync = false,
            includeSubfolders = true
        )

        // 1. First sync: must zip & upload 1 .zip directly into /SageSaveSync (#9155700)
        vmA.syncSinglePairNow(pairA)
        waitUntilSyncIdle(vmA)

        // ZERO subfolder creation or move attempts!
        assertEquals("Must perform ZERO nested POST /folders calls", 0, mockServer.nestedFolderPostAttempts.get())
        assertEquals("Only SageSaveSync should exist in FileJump folders", 1, mockServer.folders.size)

        val zipFiles = mockServer.getNonManifestFiles()
        assertEquals("Expected exactly 1 ZIP archive inside /SageSaveSync (banner=${vmA.bannerNotice.value})", 1, zipFiles.size)
        val uploadedZip = zipFiles.first()
        assertEquals("ZIP must land directly inside /SageSaveSync (#9155700)", 9155700, uploadedZip.folderId)
        assertTrue("ZIP name should include _v1.zip: ${uploadedZip.name}", uploadedZip.name.endsWith("_v1.zip"))

        // Verify temporary cache ZIP was cleaned up
        val leftoverTempZips = vmA.zipEngine.getTempZipCacheDir().listFiles()?.filter { it.name.endsWith(".zip") }.orEmpty()
        assertTrue("Temp cache ZIPs must be cleaned up after upload: $leftoverTempZips", leftoverTempZips.isEmpty())

        // 2. Second immediate sync with no local changes: MUST SKIP with 0 uploads and 0 downloads!
        mockServer.nonManifestUploadCount.set(0)
        mockServer.nonManifestDownloadCount.set(0)
        vmA.syncSinglePairNow(pairA)
        waitUntilSyncIdle(vmA)

        assertEquals("Unchanged second sync must upload 0 ZIPs", 0, mockServer.nonManifestUploadCount.get())
        assertEquals("Unchanged second sync must download 0 ZIPs", 0, mockServer.nonManifestDownloadCount.get())
        assertTrue(
            "Banner should indicate up-to-date skip: ${vmA.bannerNotice.value}",
            vmA.bannerNotice.value?.contains("Up to date (v1)", ignoreCase = true) == true
        )
    }

    @Test
    fun `two-device sync auto-extracts nested folders on Device B keeping extra local files and tracks latest versions v1 to v2 to v3`() = runBlocking {
        val vmA = buildDeviceViewModel(dbA, "dev_a_fj_prefs", "dev_a_zip_prefs")
        val vmB = buildDeviceViewModel(dbB, "dev_b_fj_prefs", "dev_b_zip_prefs")

        val dirA = File(tempRoot, "devA/WindWakerHD Plus").apply { mkdirs() }
        val dirB = File(tempRoot, "devB/WindWakerHD Plus").apply { mkdirs() }

        // Seed Device A with multi-subfolder save tree + empty subfolder
        File(dirA, "save").mkdirs()
        File(dirA, "states").mkdirs()
        File(dirA, "empty_sub").mkdirs()
        val saveA = File(dirA, "save/slot1.gci").apply { writeText("SAVE_V1_FROM_A") }
        val stateA = File(dirA, "states/quick.sav").apply { writeBytes(ByteArray(40_000) { (it % 199).toByte() }) }

        // Seed Device B with an extra local-only file + an older copy of save/slot1.gci
        File(dirB, "save").mkdirs()
        val extraLocalB = File(dirB, "device_b_extra_notes.txt").apply {
            writeText("KEEP_ME_ON_DEVICE_B")
            setLastModified(System.currentTimeMillis() - 60_000L)
        }
        val oldSaveB = File(dirB, "save/slot1.gci").apply {
            writeText("OLD_SAVE_ON_B")
            setLastModified(System.currentTimeMillis() - 60_000L)
        }

        val pairId = vmA.fileEngine.buildCanonicalPairId("WindWakerHD Plus")
        val pairA = SyncPair(
            id = pairId,
            name = "WindWakerHD Plus",
            localUri = dirA.absolutePath,
            targetType = SyncTargetType.CLOUD.name,
            conflictPolicy = ConflictPolicy.KEEP_MOST_RECENT.name,
            syncDirection = SyncDirection.TWO_WAY.name,
            autoSync = false,
            includeSubfolders = true
        )
        val pairB = pairA.copy(localUri = dirB.absolutePath)

        // STEP 1: Device A uploads v1
        vmA.syncSinglePairNow(pairA)
        waitUntilSyncIdle(vmA)
        assertEquals(1, mockServer.getNonManifestFiles().size)
        assertTrue(mockServer.getNonManifestFiles().first().name.endsWith("_v1.zip"))

        // STEP 2: Device B syncs -> downloads v1, overwrites save/slot1.gci, creates states/ & empty_sub/, KEEPS extra local file!
        vmB.syncSinglePairNow(pairB)
        waitUntilSyncIdle(vmB)

        assertEquals("Device B must receive Device A's v1 save", "SAVE_V1_FROM_A", oldSaveB.readText())
        assertArrayEquals("Device B must receive binary states/quick.sav", stateA.readBytes(), File(dirB, "states/quick.sav").readBytes())
        assertTrue("Device B must preserve empty_sub directory", File(dirB, "empty_sub").isDirectory)
        assertTrue("Device B extra local file MUST be preserved untouched!", extraLocalB.exists())
        assertEquals("KEEP_ME_ON_DEVICE_B", extraLocalB.readText())

        // STEP 2b: Device B syncs again immediately -> extra local file must NOT trigger false re-upload!
        mockServer.nonManifestUploadCount.set(0)
        mockServer.nonManifestDownloadCount.set(0)
        vmB.syncSinglePairNow(pairB)
        waitUntilSyncIdle(vmB)
        assertEquals("Device B resync after merge-extract must upload 0 ZIPs", 0, mockServer.nonManifestUploadCount.get())
        assertEquals("Device B resync after merge-extract must download 0 ZIPs", 0, mockServer.nonManifestDownloadCount.get())

        // STEP 3: Device A edits save/slot1.gci -> uploads v2 and DELETES old v1.zip in /SageSaveSync!
        saveA.writeText("SAVE_V2_UPDATED_ON_A")
        saveA.setLastModified(System.currentTimeMillis() + 5_000L)
        vmA.syncSinglePairNow(pairA)
        waitUntilSyncIdle(vmA)

        val zipsAfterV2 = mockServer.getNonManifestFiles()
        assertEquals("Only the single latest v2 ZIP must remain in /SageSaveSync (found ${zipsAfterV2.map { it.name }})", 1, zipsAfterV2.size)
        assertTrue("Remaining ZIP must be v2: ${zipsAfterV2.first().name}", zipsAfterV2.first().name.endsWith("_v2.zip"))

        // STEP 4: Device B syncs -> detects cloud v2 > local baseline v1 -> pulls v2 cleanly!
        vmB.syncSinglePairNow(pairB)
        waitUntilSyncIdle(vmB)
        assertEquals("Device B must receive v2 save from Device A", "SAVE_V2_UPDATED_ON_A", File(dirB, "save/slot1.gci").readText())
        assertTrue("Device B extra local file must STILL be preserved after v2 extract", extraLocalB.exists())

        // STEP 5: Device B edits states/quick.sav -> uploads v3 and replaces v2.zip!
        val updatedStateBytes = "STATE_V3_FROM_DEVICE_B".toByteArray()
        File(dirB, "states/quick.sav").apply {
            writeBytes(updatedStateBytes)
            setLastModified(System.currentTimeMillis() + 10_000L)
        }
        vmB.syncSinglePairNow(pairB)
        waitUntilSyncIdle(vmB)

        val zipsAfterV3 = mockServer.getNonManifestFiles()
        assertEquals("Only v3 ZIP should remain in /SageSaveSync", 1, zipsAfterV3.size)
        assertTrue("Remaining ZIP must be v3: ${zipsAfterV3.first().name}", zipsAfterV3.first().name.endsWith("_v3.zip"))

        // STEP 6: Device A syncs -> detects cloud v3 > local baseline v2 -> downloads v3!
        vmA.syncSinglePairNow(pairA)
        waitUntilSyncIdle(vmA)
        assertArrayEquals("Device A must receive v3 state from Device B", updatedStateBytes, File(dirA, "states/quick.sav").readBytes())
        assertEquals("Zero nested folder creation calls across entire two-device lifecycle", 0, mockServer.nestedFolderPostAttempts.get())
    }

    @Test
    fun `offline conflict honors KEEP_MOST_RECENT and KEEP_BOTH creates local backup before extracting cloud ZIP`() = runBlocking {
        val vmA = buildDeviceViewModel(dbA, "dev_a_fj_prefs", "dev_a_zip_prefs")
        val vmB = buildDeviceViewModel(dbB, "dev_b_fj_prefs", "dev_b_zip_prefs")

        val dirA = File(tempRoot, "conflictA/GameSaves").apply { mkdirs() }
        val dirB = File(tempRoot, "conflictB/GameSaves").apply { mkdirs() }
        File(dirA, "slot.sav").writeText("INITIAL_V1")

        val pairId = vmA.fileEngine.buildCanonicalPairId("GameSaves")
        val pairA = SyncPair(
            id = pairId,
            name = "GameSaves",
            localUri = dirA.absolutePath,
            targetType = SyncTargetType.CLOUD.name,
            conflictPolicy = ConflictPolicy.KEEP_MOST_RECENT.name,
            syncDirection = SyncDirection.TWO_WAY.name,
            autoSync = false,
            includeSubfolders = true
        )
        val pairB = pairA.copy(localUri = dirB.absolutePath)

        // Both devices sync v1
        vmA.syncSinglePairNow(pairA)
        waitUntilSyncIdle(vmA)
        vmB.syncSinglePairNow(pairB)
        waitUntilSyncIdle(vmB)
        assertEquals("INITIAL_V1", File(dirB, "slot.sav").readText())

        // Both devices edit offline; Device A has a NEWER timestamp (+30s) and uploads v2 first
        val baseTime = System.currentTimeMillis()
        File(dirA, "slot.sav").apply {
            writeText("NEWER_EDIT_FROM_A_V2")
            setLastModified(baseTime + 30_000L)
        }
        File(dirB, "slot.sav").apply {
            writeText("OLDER_OFFLINE_EDIT_ON_B")
            setLastModified(baseTime + 5_000L)
        }

        vmA.syncSinglePairNow(pairA)
        waitUntilSyncIdle(vmA)

        // Device B syncs with KEEP_BOTH -> backs up OLDER_OFFLINE_EDIT_ON_B and extracts NEWER_EDIT_FROM_A_V2
        vmB.syncSinglePairNow(pairB.copy(conflictPolicy = ConflictPolicy.KEEP_BOTH.name))
        waitUntilSyncIdle(vmB)

        assertEquals("NEWER_EDIT_FROM_A_V2", File(dirB, "slot.sav").readText())
        val conflictBackups = dirB.listFiles()?.filter { it.name.contains("_conflict_") }.orEmpty()
        assertEquals("KEEP_BOTH must create a conflict backup of Device B's displaced file", 1, conflictBackups.size)
        assertEquals("OLDER_OFFLINE_EDIT_ON_B", conflictBackups.first().readText())
    }

    @Test
    fun `when FileJump returns HTTP 500 on ZIP upload, manifest is NOT corrupted and temp cache ZIP is cleaned up`() = runBlocking {
        mockServer.failAllFileUploadsWith500 = true
        val vmA = buildDeviceViewModel(dbA, "dev_a_fj_prefs", "dev_a_zip_prefs")

        val dirA = File(tempRoot, "failTest/FailingFolder").apply { mkdirs() }
        File(dirA, "save.bin").writeBytes(ByteArray(8192) { 7 })

        val pair = SyncPair(
            id = vmA.fileEngine.buildCanonicalPairId("FailingFolder"),
            name = "FailingFolder",
            localUri = dirA.absolutePath,
            targetType = SyncTargetType.CLOUD.name,
            conflictPolicy = ConflictPolicy.KEEP_MOST_RECENT.name,
            syncDirection = SyncDirection.TWO_WAY.name,
            autoSync = false,
            includeSubfolders = true
        )

        vmA.syncSinglePairNow(pair)
        waitUntilSyncIdle(vmA)

        assertEquals("Manifest must NOT be pushed when ZIP upload failed", null, mockServer.files.values.firstOrNull { it.name == ".sagesavesync_manifest.json" })
        val notice = vmA.bannerNotice.value.orEmpty()
        assertTrue("Banner should report failure and HTTP 500: $notice", notice.contains("failed", ignoreCase = true) && notice.contains("500"))
        val leftover = vmA.zipEngine.getTempZipCacheDir().listFiles()?.filter { it.name.endsWith(".zip") }.orEmpty()
        assertTrue("Temp cache ZIP must be deleted even on upload failure", leftover.isEmpty())
    }

    @Test
    fun `zip-slip path traversal entries are strictly blocked during extraction`() = runBlocking {
        val engine = WifiDirectAndFileEngine(context)
        val zipEngine = ZipArchiveEngine(context, engine, prefsName = "dev_a_zip_prefs")

        val evilZip = File(tempRoot, "evil_slip.zip")
        ZipOutputStream(FileOutputStream(evilZip)).use { zos ->
            zos.putNextEntry(ZipEntry("../../escaped_evil.txt"))
            zos.write("PWNED".toByteArray())
            zos.closeEntry()
        }

        val targetDir = File(tempRoot, "safe/target_dir").apply { mkdirs() }
        val escapedFile = File(tempRoot, "escaped_evil.txt")
        assertFalse(escapedFile.exists())

        val result = zipEngine.extractZipToLocalFolder(
            zipFile = evilZip,
            targetRootPath = targetDir.absolutePath,
            isCancelled = { false },
            onProgress = { _, _, _, _ -> }
        )

        assertTrue("Malicious Zip-Slip entry must fail extraction", result.isFailure)
        assertTrue(
            "Failure must be SecurityException: ${result.exceptionOrNull()}",
            result.exceptionOrNull() is SecurityException
        )
        assertFalse("Escaped file must NEVER be written outside targetDir", escapedFile.exists())
    }

    @Test
    fun `handles strict per_page 422 rejection cleanly when listing flat SageSaveSync ZIP archives`() = runBlocking {
        mockServer.rejectPerPageParam = true
        val vmA = buildDeviceViewModel(dbA, "dev_a_fj_prefs", "dev_a_zip_prefs")

        val dirA = File(tempRoot, "strictPage/RetroSaves").apply { mkdirs() }
        for (i in 1..20) {
            File(dirA, "slot_%02d.srm".format(i)).writeText("SRAM_DATA_$i")
        }

        val pair = SyncPair(
            id = vmA.fileEngine.buildCanonicalPairId("RetroSaves"),
            name = "RetroSaves",
            localUri = dirA.absolutePath,
            targetType = SyncTargetType.CLOUD.name,
            conflictPolicy = ConflictPolicy.KEEP_MOST_RECENT.name,
            syncDirection = SyncDirection.TWO_WAY.name,
            autoSync = false,
            includeSubfolders = true
        )

        vmA.syncSinglePairNow(pair)
        waitUntilSyncIdle(vmA)

        assertEquals("Single ZIP must upload cleanly despite per_page 422", 1, mockServer.getNonManifestFiles().size)

        mockServer.nonManifestUploadCount.set(0)
        vmA.syncSinglePairNow(pair)
        waitUntilSyncIdle(vmA)
        assertEquals("Second sync must find ZIP on strict server and skip with 0 uploads", 0, mockServer.nonManifestUploadCount.get())
    }

    @Test
    fun `keep-awake foreground service starts during sync, stops cleanly after finish, and dispatches notification Cancel Sync action`() = runBlocking {
        val vmA = buildDeviceViewModel(dbA, "dev_a_fj_prefs", "dev_a_zip_prefs")
        val dirA = File(tempRoot, "keepAwake/GameFolder").apply { mkdirs() }
        File(dirA, "save.bin").writeBytes(ByteArray(32 * 1024) { it.toByte() })

        val pair = SyncPair(
            id = vmA.fileEngine.buildCanonicalPairId("GameFolder"),
            name = "GameFolder",
            localUri = dirA.absolutePath,
            targetType = SyncTargetType.CLOUD.name,
            conflictPolicy = ConflictPolicy.KEEP_MOST_RECENT.name,
            syncDirection = SyncDirection.TWO_WAY.name,
            autoSync = false,
            includeSubfolders = true
        )

        vmA.syncSinglePairNow(pair)
        waitUntilSyncIdle(vmA)

        // After sync completes, keep-awake session and fallback wake locks must be cleanly released
        assertFalse(
            "Keep-awake session must stop after sync completes",
            SyncKeepAwakeService.isKeepAwakeSessionActive()
        )

        // Directly verify SyncKeepAwakeService foreground promotion and Cancel Sync notification action
        val cancelTriggered = AtomicBoolean(false)
        SyncKeepAwakeService.startKeepAwake(
            context = context,
            title = "Uploading ZIP (v1) • GameFolder",
            message = "Uploading 10 MB / 20 MB (50%)",
            onCancel = { cancelTriggered.set(true) }
        )
        assertTrue("Keep-awake session must be active after startKeepAwake", SyncKeepAwakeService.isKeepAwakeSessionActive())

        val startIntent = Intent(context, SyncKeepAwakeService::class.java).apply {
            action = SyncKeepAwakeService.ACTION_START_SYNC
        }
        val controller = Robolectric.buildService(SyncKeepAwakeService::class.java, startIntent)
            .create()
            .startCommand(0, 1)
        assertTrue("SyncKeepAwakeService must be running in foreground", SyncKeepAwakeService.isServiceRunning)

        val cancelIntent = Intent(context, SyncKeepAwakeService::class.java).apply {
            action = SyncKeepAwakeService.ACTION_CANCEL_SYNC
        }
        controller.get().onStartCommand(cancelIntent, 0, 2)
        assertTrue("Notification Cancel Sync action must invoke registered cancel callback", cancelTriggered.get())
        assertFalse("Service must clear running flag after Cancel Sync", SyncKeepAwakeService.isServiceRunning)

        SyncKeepAwakeService.stopKeepAwake(context)
        assertFalse("Keep-awake session must be inactive after stopKeepAwake", SyncKeepAwakeService.isKeepAwakeSessionActive())
        controller.destroy()
        Unit
    }

    /**
     * Lightweight in-process FileJump REST API v1 mock server faithfully mimicking FileJump's real
     * behavior: flat `/SageSaveSync` single-file upload/list/delete/download works, while nested
     * `POST /folders` can be strictly rejected with HTTP 500 to verify ZERO subfolder API calls.
     */
    private class FakeFileJumpServer {
        data class FolderRec(val id: Int, val name: String, var parentId: Int?, val deletedAt: String? = null)
        data class FileRec(val id: Int, var name: String, val folderId: Int?, val bytes: ByteArray, val updatedAt: String)

        private val nextId = AtomicInteger(100)
        val folders = ConcurrentHashMap<Int, FolderRec>()
        val files = ConcurrentHashMap<Int, FileRec>()
        val uploadPostCount = AtomicInteger(0)
        val nonManifestUploadCount = AtomicInteger(0)
        val nonManifestDownloadCount = AtomicInteger(0)
        val nestedFolderPostAttempts = AtomicInteger(0)

        @Volatile var rejectPerPageParam: Boolean = false
        @Volatile var failAllFileUploadsWith500: Boolean = false
        @Volatile var forbidNestedFolderCreation: Boolean = true

        private var server: HttpServer? = null
        var baseUrl: String = ""
            private set

        fun getNonManifestFiles(): List<FileRec> =
            files.values.filter { !it.name.equals(".sagesavesync_manifest.json", ignoreCase = true) }

        fun start() {
            val s = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
            s.createContext("/api/v1/") { exchange ->
                try {
                    handle(exchange)
                } catch (e: Exception) {
                    sendJson(exchange, 500, """{"error":"${e.message}"}""")
                }
            }
            s.start()
            server = s
            baseUrl = "http://127.0.0.1:${s.address.port}/api/v1"
        }

        fun stop() {
            server?.stop(0)
        }

        private fun parseQuery(query: String?): Map<String, String> {
            if (query.isNullOrBlank()) return emptyMap()
            return query.split("&").mapNotNull { part ->
                val idx = part.indexOf('=')
                if (idx <= 0) null else part.substring(0, idx) to part.substring(idx + 1)
            }.toMap()
        }

        private fun handle(ex: HttpExchange) {
            val auth = ex.requestHeaders.getFirst("Authorization").orEmpty()
            if (!auth.startsWith("Bearer ")) {
                sendJson(ex, 401, """{"message":"Unauthenticated"}""")
                return
            }

            val path = ex.requestURI.path.removePrefix("/api/v1")
            val query = parseQuery(ex.requestURI.rawQuery)
            val method = ex.requestMethod.uppercase()

            if (method == "GET" && rejectPerPageParam && query.containsKey("per_page")) {
                sendJson(ex, 422, """{"message":"The per_page field is not supported."}""")
                return
            }

            when {
                method == "GET" && path == "/folders" -> {
                    val parentFilter = (query["parent_id"] ?: query["folder_id"] ?: query["parentId"])?.toIntOrNull()
                    val all = folders.values
                        .filter { if (parentFilter != null) it.parentId == parentFilter else true }
                        .sortedBy { it.id }
                    val arr = JSONArray()
                    all.forEach { f ->
                        arr.put(
                            JSONObject().apply {
                                put("id", f.id)
                                put("name", f.name)
                                put("parent_id", f.parentId ?: JSONObject.NULL)
                                put("deleted_at", f.deletedAt ?: JSONObject.NULL)
                                put("type", "folder")
                                put("updated_at", "2026-01-01T00:00:00Z")
                            }
                        )
                    }
                    sendJson(ex, 200, JSONObject().apply {
                        put("data", arr)
                        put("current_page", 1)
                        put("last_page", 1)
                    }.toString())
                }

                method == "POST" && path == "/folders" -> {
                    val bodyStr = ex.requestBody.readBytes().toString(Charsets.UTF_8)
                    val obj = try {
                        JSONObject(bodyStr)
                    } catch (_: Exception) {
                        JSONObject()
                    }
                    val name = obj.optString("name", "").trim()
                    val hasParent = listOf("parent_id", "parentId", "folder_id", "parent_folder_id").any {
                        obj.has(it) && !obj.isNull(it) && obj.optString(it).isNotBlank()
                    }
                    if (forbidNestedFolderCreation && (hasParent || !name.equals("SageSaveSync", ignoreCase = true))) {
                        nestedFolderPostAttempts.incrementAndGet()
                        sendJson(ex, 500, """{"message":"Nested folder creation disabled on FileJump"}""")
                        return
                    }
                    val created = FolderRec(nextId.incrementAndGet(), name, null)
                    folders[created.id] = created
                    sendJson(ex, 201, JSONObject().apply {
                        put("folder", JSONObject().apply {
                            put("id", created.id)
                            put("name", created.name)
                            put("parent_id", JSONObject.NULL)
                        })
                    }.toString())
                }

                method == "GET" && path == "/files" -> {
                    val folderFilter = query["folder_id"]?.toIntOrNull()
                    val all = files.values
                        .filter { if (folderFilter != null) it.folderId == folderFilter else true }
                        .sortedBy { it.id }
                    val arr = JSONArray()
                    all.forEach { f ->
                        arr.put(
                            JSONObject().apply {
                                put("id", f.id)
                                put("name", f.name)
                                put("parent_id", JSONObject.NULL)
                                put("folder_id", f.folderId ?: JSONObject.NULL)
                                put("size", f.bytes.size)
                                put("mime_type", if (f.name.endsWith(".zip")) "application/zip" else "application/json")
                                put("updated_at", f.updatedAt)
                            }
                        )
                    }
                    sendJson(ex, 200, JSONObject().apply {
                        put("data", arr)
                        put("current_page", 1)
                        put("last_page", 1)
                    }.toString())
                }

                method == "POST" && path == "/files" -> {
                    val contentType = ex.requestHeaders.getFirst("Content-Type").orEmpty()
                    val rawBody = ex.requestBody.readBytes()
                    if (failAllFileUploadsWith500) {
                        sendJson(ex, 500, """{"message":"Simulated FileJump storage error"}""")
                        return
                    }
                    val parsed = parseMultipart(contentType, rawBody)
                    val folderId = (parsed.fields["folder_id"] ?: parsed.fields["parentId"])?.toIntOrNull()
                    var fileName = parsed.fileName ?: "uploaded.bin"
                    val fileBytes = parsed.fileBytes ?: ByteArray(0)

                    val hasCollision = files.values.any {
                        it.folderId == folderId && it.name.equals(fileName, ignoreCase = true)
                    }
                    if (hasCollision) {
                        val dot = fileName.lastIndexOf('.')
                        fileName = if (dot > 0) {
                            "${fileName.substring(0, dot)} (1)${fileName.substring(dot)}"
                        } else {
                            "$fileName (1)"
                        }
                    }

                    val rec = FileRec(
                        id = nextId.incrementAndGet(),
                        name = fileName,
                        folderId = folderId,
                        bytes = fileBytes,
                        updatedAt = "2026-01-01T00:00:00Z"
                    )
                    files[rec.id] = rec
                    uploadPostCount.incrementAndGet()
                    if (!fileName.equals(".sagesavesync_manifest.json", ignoreCase = true)) {
                        nonManifestUploadCount.incrementAndGet()
                    }
                    sendJson(ex, 201, JSONObject().apply {
                        put("data", JSONObject().apply {
                            put("id", rec.id)
                            put("name", rec.name)
                            put("folder_id", rec.folderId ?: JSONObject.NULL)
                            put("size", rec.bytes.size)
                        })
                    }.toString())
                }

                method == "DELETE" && path.startsWith("/files/") -> {
                    val id = path.removePrefix("/files/").toIntOrNull()
                    if (id != null && files.remove(id) != null) {
                        sendJson(ex, 200, """{"success":true}""")
                    } else {
                        sendJson(ex, 404, """{"message":"Not found"}""")
                    }
                }

                method == "PUT" && path.startsWith("/files/") -> {
                    val id = path.removePrefix("/files/").toIntOrNull()
                    val rec = id?.let { files[it] }
                    if (rec == null) {
                        sendJson(ex, 404, """{"message":"Not found"}""")
                    } else {
                        val body = JSONObject(ex.requestBody.readBytes().toString(Charsets.UTF_8))
                        rec.name = body.optString("name", rec.name)
                        sendJson(ex, 200, """{"data":{"id":${rec.id},"name":"${rec.name}"}}""")
                    }
                }

                method == "GET" && path.startsWith("/files/") && path.endsWith("/download") -> {
                    val id = path.removePrefix("/files/").removeSuffix("/download").toIntOrNull()
                    val rec = id?.let { files[it] }
                    if (rec == null) {
                        sendJson(ex, 404, """{"message":"Not found"}""")
                    } else {
                        if (!rec.name.equals(".sagesavesync_manifest.json", ignoreCase = true)) {
                            nonManifestDownloadCount.incrementAndGet()
                        }
                        ex.responseHeaders.add("Content-Type", "application/octet-stream")
                        ex.sendResponseHeaders(200, rec.bytes.size.toLong())
                        ex.responseBody.use { it.write(rec.bytes) }
                    }
                }

                else -> sendJson(ex, 404, """{"message":"Unknown endpoint $method $path"}""")
            }
        }

        private data class ParsedMultipart(
            val fields: Map<String, String>,
            val fileName: String?,
            val fileBytes: ByteArray?
        )

        private fun parseMultipart(contentType: String, body: ByteArray): ParsedMultipart {
            val boundary = contentType.substringAfter("boundary=", "").trim().trim('"')
            val delimiter = "--$boundary".toByteArray(Charsets.ISO_8859_1)
            val fields = mutableMapOf<String, String>()
            var fileName: String? = null
            var fileBytes: ByteArray? = null

            val parts = splitByBytes(body, delimiter)
            for (part in parts) {
                if (part.size < 4) continue
                val headerEnd = indexOfBytes(part, "\r\n\r\n".toByteArray(Charsets.ISO_8859_1))
                if (headerEnd < 0) continue
                val headersStr = String(part, 0, headerEnd, Charsets.UTF_8)
                val contentStart = headerEnd + 4
                var contentEnd = part.size
                if (contentEnd >= 2 && part[contentEnd - 2] == '\r'.code.toByte() && part[contentEnd - 1] == '\n'.code.toByte()) {
                    contentEnd -= 2
                }
                if (contentStart > contentEnd) continue
                val content = part.copyOfRange(contentStart, contentEnd)
                val nameMatch = Regex("""name="([^"]+)"""").find(headersStr)
                val fieldName = nameMatch?.groupValues?.get(1) ?: continue
                val fileMatch = Regex("""filename="([^"]+)"""").find(headersStr)
                if (fileMatch != null) {
                    fileName = fileMatch.groupValues[1]
                    fileBytes = content
                } else {
                    fields[fieldName] = String(content, Charsets.UTF_8)
                }
            }
            return ParsedMultipart(fields, fileName, fileBytes)
        }

        private fun indexOfBytes(data: ByteArray, pattern: ByteArray, fromIndex: Int = 0): Int {
            outer@ for (i in fromIndex..(data.size - pattern.size)) {
                for (j in pattern.indices) {
                    if (data[i + j] != pattern[j]) continue@outer
                }
                return i
            }
            return -1
        }

        private fun splitByBytes(data: ByteArray, delim: ByteArray): List<ByteArray> {
            val res = mutableListOf<ByteArray>()
            var start = 0
            while (true) {
                val idx = indexOfBytes(data, delim, start)
                if (idx < 0) break
                if (idx > start) {
                    res.add(data.copyOfRange(start, idx))
                }
                start = idx + delim.size
                if (start + 2 <= data.size && data[start] == '\r'.code.toByte() && data[start + 1] == '\n'.code.toByte()) {
                    start += 2
                }
            }
            return res
        }

        private fun sendJson(ex: HttpExchange, status: Int, json: String) {
            val bytes = json.toByteArray(Charsets.UTF_8)
            ex.responseHeaders.add("Content-Type", "application/json")
            ex.sendResponseHeaders(status, bytes.size.toLong())
            ex.responseBody.use { it.write(bytes) }
        }
    }
}
