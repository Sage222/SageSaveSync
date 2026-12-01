package com.example

import android.content.Context
import android.os.Looper
import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import org.robolectric.Shadows.shadowOf
import com.example.data.ConflictPolicy
import com.example.data.FileJumpClient
import com.example.data.LocalSyncDatabase
import com.example.data.SyncDirection
import com.example.data.SyncPair
import com.example.data.SyncTargetType
import com.example.data.WifiDirectAndFileEngine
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
import org.robolectric.RobolectricTestRunner
import org.robolectric.annotation.Config
import java.io.File
import java.net.InetSocketAddress
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [36])
class FileJumpSyncIntegrationTest {

    private lateinit var context: Context
    private lateinit var db: LocalSyncDatabase
    private lateinit var tempRoot: File
    private lateinit var mockServer: FakeFileJumpServer

    @Before
    fun setUp() {
        context = ApplicationProvider.getApplicationContext()
        context.getSharedPreferences("sagesavesync_filejump_prefs", Context.MODE_PRIVATE).edit().clear().commit()
        db = Room.inMemoryDatabaseBuilder(context, LocalSyncDatabase::class.java)
            .allowMainThreadQueries()
            .build()
        tempRoot = File(context.cacheDir, "sync_test_${System.nanoTime()}").apply { mkdirs() }
        mockServer = FakeFileJumpServer()
        mockServer.start()
    }

    @After
    fun tearDown() {
        mockServer.stop()
        db.close()
        tempRoot.deleteRecursively()
    }

    private suspend fun waitUntilSyncIdle(vm: SyncViewModel, timeoutMs: Long = 20_000L) {
        val start = System.currentTimeMillis()
        // Pump main looper so viewModelScope.launch starts immediately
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
    fun `full upload of 22 files and nested subfolders skips identical on second sync and overwrites modified in-place`() = runBlocking {
        val client = FileJumpClient(context, baseUrl = mockServer.baseUrl)
        val engine = WifiDirectAndFileEngine(context)
        val vm = SyncViewModel(db.localSyncDao(), engine, client)
        client.saveApiTokenLocally("test_valid_token_123456")

        // Create local folder with 22 files (>15 Laravel page size!) and nested subfolders
        val localPairDir = File(tempRoot, "DOS Games").apply { mkdirs() }
        val subDir1 = File(localPairDir, "DOOM").apply { mkdirs() }
        val subDir2 = File(subDir1, "SAVES").apply { mkdirs() }

        val expectedContents = mutableMapOf<String, ByteArray>()
        for (i in 1..18) {
            val f = File(localPairDir, "file_%02d.dat".format(i))
            val bytes = "Content for root file $i - ${"A".repeat(i * 128)}".toByteArray()
            f.writeBytes(bytes)
            expectedContents["file_%02d.dat".format(i)] = bytes
        }
        val testTxt = File(localPairDir, "test.txt")
        testTxt.writeText("Version 1 original text")
        expectedContents["test.txt"] = testTxt.readBytes()

        val wadFile = File(subDir1, "DOOM.WAD")
        val wadBytes = ByteArray(200_000) { (it % 251).toByte() }
        wadFile.writeBytes(wadBytes)
        expectedContents["DOOM/DOOM.WAD"] = wadBytes

        val saveFile = File(subDir2, "slot1.sav")
        val saveBytes = "SAVEGAME_SLOT_1_V1".toByteArray()
        saveFile.writeBytes(saveBytes)
        expectedContents["DOOM/SAVES/slot1.sav"] = saveBytes

        val pair = SyncPair(
            id = engine.buildCanonicalPairId(localPairDir.absolutePath),
            name = engine.extractRelativeStoragePath(localPairDir.absolutePath),
            localUri = localPairDir.absolutePath,
            targetType = SyncTargetType.HYBRID.name,
            conflictPolicy = ConflictPolicy.KEEP_MOST_RECENT.name,
            syncDirection = SyncDirection.TWO_WAY.name,
            autoSync = false,
            includeSubfolders = true
        )

        // 1. FIRST SYNC: Upload all 21 files + 2 subfolders to empty FileJump
        vm.syncSinglePairNow(pair)
        waitUntilSyncIdle(vm)

        val uploadedFiles = mockServer.getNonManifestFiles()
        assertEquals(
            "Expected all 21 actual files uploaded to FileJump (banner=${vm.bannerNotice.value})",
            21,
            uploadedFiles.size
        )
        // Verify binary streaming fidelity of 200 KB file
        val remoteWad = uploadedFiles.firstOrNull { it.name == "DOOM.WAD" }
        assertNotNull("DOOM.WAD should exist on FileJump", remoteWad)
        assertArrayEquals("Streamed bytes must match original DOOM.WAD", wadBytes, remoteWad!!.bytes)

        val uploadsAfterFirstSync = mockServer.uploadPostCount.get()
        assertTrue("Banner should report success: ${vm.bannerNotice.value}", vm.bannerNotice.value?.contains("23 uploaded") == true)

        // 2. SECOND SYNC (no changes): Must skip ALL 21 identical files and perform ZERO non-manifest uploads!
        mockServer.nonManifestUploadCount.set(0)
        vm.syncSinglePairNow(pair)
        waitUntilSyncIdle(vm)

        assertEquals(
            "Second sync with identical files must upload 0 files (banner=${vm.bannerNotice.value})",
            0,
            mockServer.nonManifestUploadCount.get()
        )
        assertTrue(
            "Banner should report identical skipped: ${vm.bannerNotice.value}",
            vm.bannerNotice.value?.contains("identical skipped") == true
        )

        // 3. MODIFY test.txt locally (newer timestamp) -> Must replace IN-PLACE without "test (1).txt"!
        delay(20L)
        testTxt.writeText("Version 2 UPDATED content!!")
        testTxt.setLastModified(System.currentTimeMillis() + 10_000L)
        mockServer.nonManifestUploadCount.set(0)

        vm.syncSinglePairNow(pair)
        waitUntilSyncIdle(vm)

        assertEquals("Only modified test.txt should be uploaded", 1, mockServer.nonManifestUploadCount.get())
        val testEntries = mockServer.getNonManifestFiles().filter { it.name.startsWith("test", ignoreCase = true) }
        assertEquals("Must have exactly 1 test.txt (no test (1).txt duplicate)", 1, testEntries.size)
        assertEquals("test.txt", testEntries.first().name)
        assertEquals("Version 2 UPDATED content!!", String(testEntries.first().bytes))

        // 4. DELETE local save file -> Pressing Sync must re-download it from FileJump!
        assertTrue(saveFile.delete())
        assertFalse(saveFile.exists())

        vm.syncSinglePairNow(pair)
        waitUntilSyncIdle(vm)

        assertTrue("Deleted local file must be re-downloaded from FileJump", saveFile.exists())
        assertArrayEquals(saveBytes, saveFile.readBytes())
        assertTrue("First sync had > 21 posts: $uploadsAfterFirstSync", uploadsAfterFirstSync >= 21)
    }

    @Test
    fun `handles strict per_page 422 rejection and still syncs all files across multiple 15-item pages`() = runBlocking {
        mockServer.rejectPerPageParam = true
        mockServer.pageSize = 15

        val client = FileJumpClient(context, baseUrl = mockServer.baseUrl)
        val engine = WifiDirectAndFileEngine(context)
        val vm = SyncViewModel(db.localSyncDao(), engine, client)
        client.saveApiTokenLocally("test_valid_token_123456")

        val localPairDir = File(tempRoot, "StrictPaginationFolder").apply { mkdirs() }
        for (i in 1..20) {
            File(localPairDir, "item_%02d.txt".format(i)).writeText("Payload #$i")
        }

        val pair = SyncPair(
            id = engine.buildCanonicalPairId(localPairDir.absolutePath),
            name = engine.extractRelativeStoragePath(localPairDir.absolutePath),
            localUri = localPairDir.absolutePath,
            targetType = SyncTargetType.HYBRID.name,
            conflictPolicy = ConflictPolicy.KEEP_MOST_RECENT.name,
            syncDirection = SyncDirection.TWO_WAY.name,
            autoSync = false,
            includeSubfolders = true
        )

        vm.syncSinglePairNow(pair)
        waitUntilSyncIdle(vm)

        assertEquals(
            "All 20 files must upload even when server returns HTTP 422 for per_page",
            20,
            mockServer.getNonManifestFiles().size
        )

        // Second sync must fetch page 1 (15 items) AND page 2 (5 items) and skip all 20
        mockServer.nonManifestUploadCount.set(0)
        vm.syncSinglePairNow(pair)
        waitUntilSyncIdle(vm)
        assertEquals("All 20 files across 2 pages must be recognized and skipped", 0, mockServer.nonManifestUploadCount.get())
    }

    @Test
    fun `when FileJump fails uploads, SyncViewModel does NOT upload empty manifest and surfaces exact error`() = runBlocking {
        mockServer.failAllFileUploadsWith500 = true

        val client = FileJumpClient(context, baseUrl = mockServer.baseUrl)
        val engine = WifiDirectAndFileEngine(context)
        val vm = SyncViewModel(db.localSyncDao(), engine, client)
        client.saveApiTokenLocally("test_valid_token_123456")

        val localPairDir = File(tempRoot, "FailingFolder").apply { mkdirs() }
        for (i in 1..8) {
            File(localPairDir, "fail_%02d.bin".format(i)).writeBytes(ByteArray(4096) { i.toByte() })
        }

        val pair = SyncPair(
            id = engine.buildCanonicalPairId(localPairDir.absolutePath),
            name = engine.extractRelativeStoragePath(localPairDir.absolutePath),
            localUri = localPairDir.absolutePath,
            targetType = SyncTargetType.HYBRID.name,
            conflictPolicy = ConflictPolicy.KEEP_MOST_RECENT.name,
            syncDirection = SyncDirection.TWO_WAY.name,
            autoSync = false,
            includeSubfolders = true
        )

        vm.syncSinglePairNow(pair)
        waitUntilSyncIdle(vm)

        // Must NOT have uploaded manifest when all files failed
        val manifestOnServer = mockServer.files.values.firstOrNull { it.name == ".sagesavesync_manifest.json" }
        assertEquals("Manifest must NOT be pushed when all uploads failed", null, manifestOnServer)
        val notice = vm.bannerNotice.value.orEmpty()
        assertTrue("Banner must show failure & HTTP 500 reason, got: $notice", notice.contains("failed", ignoreCase = true) && notice.contains("500"))
        assertEquals("Transferred bytes must remain 0 on complete failure", 0L, vm.transferProgress.value.transferredBytes)
    }

    @Test
    fun `handles BeDrive strict parentId HTTP 500 fallback, soft-deleted folders, and drive file-entries listing`() = runBlocking {
        mockServer.bedriveStrictMode = true
        // Seed a trashed SageSaveSync (id=50) and an active SageSaveSync (id=51) with pre-existing subfolder
        mockServer.folders[50] = FakeFileJumpServer.FolderRec(50, "SageSaveSync", null, deletedAt = "2026-01-02T00:00:00Z")
        mockServer.folders[51] = FakeFileJumpServer.FolderRec(51, "SageSaveSync", null, deletedAt = null)

        val client = FileJumpClient(context, baseUrl = mockServer.baseUrl)
        val engine = WifiDirectAndFileEngine(context)
        val vm = SyncViewModel(db.localSyncDao(), engine, client)
        client.saveApiTokenLocally("test_valid_token_123456")

        val localPairDir = File(tempRoot, "WindWaker HD Plus").apply { mkdirs() }
        val texturesDir = File(localPairDir, "Textures").apply { mkdirs() }
        File(localPairDir, "save01.gci").writeBytes("ZELDA_WW_SAVE_DATA".toByteArray())
        File(texturesDir, "link_hd.dds").writeBytes(ByteArray(32_768) { (it % 127).toByte() })

        val pair = SyncPair(
            id = engine.buildCanonicalPairId("WindWaker HD Plus"),
            name = "WindWaker HD Plus",
            localUri = localPairDir.absolutePath,
            targetType = SyncTargetType.HYBRID.name,
            conflictPolicy = ConflictPolicy.KEEP_MOST_RECENT.name,
            syncDirection = SyncDirection.TWO_WAY.name,
            autoSync = false,
            includeSubfolders = true
        )

        // 1. First sync: must pick active SageSaveSync (#51, NOT trashed #50), recover from HTTP 500
        //    on multi-key POST /folders via pure BeDrive parentId mode, and upload both files!
        vm.syncSinglePairNow(pair)
        waitUntilSyncIdle(vm)

        val uploaded = mockServer.getNonManifestFiles()
        assertEquals(
            "Both WindWaker HD Plus files must upload on BeDrive strict server (banner=${vm.bannerNotice.value})",
            2,
            uploaded.size
        )
        // Verify WindWaker HD Plus was created under active SageSaveSync (#51), NOT trashed #50!
        val wwFolder = mockServer.folders.values.firstOrNull { it.name == "WindWaker HD Plus" && it.deletedAt == null }
        assertNotNull("WindWaker HD Plus folder must exist on server", wwFolder)
        assertEquals("WindWaker HD Plus must be under active SageSaveSync #51", 51, wwFolder!!.parentId)

        // 2. Second sync: must discover existing folders & files via /drive/file-entries?folderId=...
        //    even though GET /folders?parent_id= returns [], and skip all identical files with 0 uploads!
        mockServer.nonManifestUploadCount.set(0)
        vm.syncSinglePairNow(pair)
        waitUntilSyncIdle(vm)

        assertEquals(
            "Second sync on BeDrive strict server must recognize all existing files via /drive/file-entries",
            0,
            mockServer.nonManifestUploadCount.get()
        )
    }

    @Test
    fun `when POST folders ignores parentId and honors folder_id, nests WindWakerHD Plus and all subfolders strictly under SageSaveSync`() = runBlocking {
        mockServer.folderIdOnlyCreateMode = true
        mockServer.folders[51] = FakeFileJumpServer.FolderRec(51, "SageSaveSync", null)

        val client = FileJumpClient(context, baseUrl = mockServer.baseUrl)
        val engine = WifiDirectAndFileEngine(context)
        val vm = SyncViewModel(db.localSyncDao(), engine, client)
        client.saveApiTokenLocally("test_valid_token_123456")

        val localPairDir = File(tempRoot, "WindWakerHD Plus").apply { mkdirs() }
        File(localPairDir, "game.ini").writeText("WW_CONFIG")
        listOf("save", "save1", "states", "user").forEach { sub ->
            val subDir = File(localPairDir, sub).apply { mkdirs() }
            File(subDir, "$sub.bin").writeBytes("DATA_$sub".toByteArray())
        }

        val pair = SyncPair(
            id = engine.buildCanonicalPairId("WindWakerHD Plus"),
            name = "WindWakerHD Plus",
            localUri = localPairDir.absolutePath,
            targetType = SyncTargetType.HYBRID.name,
            conflictPolicy = ConflictPolicy.KEEP_MOST_RECENT.name,
            syncDirection = SyncDirection.TWO_WAY.name,
            autoSync = false,
            includeSubfolders = true
        )

        vm.syncSinglePairNow(pair)
        waitUntilSyncIdle(vm)

        // Root must contain ONLY SageSaveSync — zero stray WindWakerHD Plus / save / save1 / states / user folders!
        val rootFolders = mockServer.folders.values.filter { it.deletedAt == null && it.parentId == null }
        assertEquals("Only SageSaveSync should exist at FileJump root: ${rootFolders.map { it.name }}", listOf("SageSaveSync"), rootFolders.map { it.name })

        // WindWakerHD Plus must be directly inside SageSaveSync (#51)
        val wwFolder = mockServer.folders.values.firstOrNull { it.name == "WindWakerHD Plus" && it.parentId == 51 }
        assertNotNull("WindWakerHD Plus must be nested inside SageSaveSync", wwFolder)

        // save, save1, states, user must ALL be nested directly inside WindWakerHD Plus
        val childNames = mockServer.folders.values
            .filter { it.parentId == wwFolder!!.id }
            .map { it.name }
            .sorted()
        assertEquals(listOf("save", "save1", "states", "user"), childNames)

        // All 5 files must exist inside their exact mirrored folders
        assertEquals("All 5 files must upload", 5, mockServer.getNonManifestFiles().size)
        for (sub in listOf("save", "save1", "states", "user")) {
            val subFolder = mockServer.folders.values.first { it.name == sub && it.parentId == wwFolder!!.id }
            val subFile = mockServer.files.values.firstOrNull { it.name == "$sub.bin" && it.folderId == subFolder.id }
            assertNotNull("Expected $sub.bin inside WindWakerHD Plus/$sub", subFile)
        }
    }

    @Test
    fun `when POST folders always creates at root, automatically relocates via file-entries move and ignores existing misplaced root folders`() = runBlocking {
        mockServer.postFoldersAlwaysCreatesAtRootMode = true
        // Seed SageSaveSync AND pre-existing misplaced root folders (just like the user's screenshot!)
        mockServer.folders[51] = FakeFileJumpServer.FolderRec(51, "SageSaveSync", null)
        mockServer.folders[60] = FakeFileJumpServer.FolderRec(60, "WindWakerHD Plus", null)
        mockServer.folders[61] = FakeFileJumpServer.FolderRec(61, "save", null)
        mockServer.folders[62] = FakeFileJumpServer.FolderRec(62, "save1", null)
        mockServer.folders[63] = FakeFileJumpServer.FolderRec(63, "states", null)
        mockServer.folders[64] = FakeFileJumpServer.FolderRec(64, "user", null)

        val client = FileJumpClient(context, baseUrl = mockServer.baseUrl)
        val engine = WifiDirectAndFileEngine(context)
        val vm = SyncViewModel(db.localSyncDao(), engine, client)
        client.saveApiTokenLocally("test_valid_token_123456")

        val localPairDir = File(tempRoot, "WindWakerHD Plus").apply { mkdirs() }
        File(localPairDir, "root_file.txt").writeText("ROOT_IN_WW")
        listOf("save", "save1", "states", "user").forEach { sub ->
            val subDir = File(localPairDir, sub).apply { mkdirs() }
            File(subDir, "slot_$sub.sav").writeBytes("SAVE_$sub".toByteArray())
        }

        val pair = SyncPair(
            id = engine.buildCanonicalPairId("WindWakerHD Plus"),
            name = "WindWakerHD Plus",
            localUri = localPairDir.absolutePath,
            targetType = SyncTargetType.HYBRID.name,
            conflictPolicy = ConflictPolicy.KEEP_MOST_RECENT.name,
            syncDirection = SyncDirection.TWO_WAY.name,
            autoSync = false,
            includeSubfolders = true
        )

        vm.syncSinglePairNow(pair)
        waitUntilSyncIdle(vm)

        // Pre-existing misplaced root folders (#60..#64) must remain untouched at root
        assertEquals(null, mockServer.folders[60]?.parentId)
        assertEquals(null, mockServer.folders[61]?.parentId)

        // A NEW WindWakerHD Plus folder must exist strictly INSIDE SageSaveSync (#51)
        val nestedWw = mockServer.folders.values.firstOrNull { it.name == "WindWakerHD Plus" && it.parentId == 51 }
        assertNotNull("New WindWakerHD Plus must be nested inside SageSaveSync #51 (banner=${vm.bannerNotice.value})", nestedWw)

        // All 4 subfolders must be nested strictly INSIDE the nested WindWakerHD Plus
        val nestedChildren = mockServer.folders.values
            .filter { it.parentId == nestedWw!!.id }
            .map { it.name }
            .sorted()
        assertEquals(listOf("save", "save1", "states", "user"), nestedChildren)

        // All 5 files must be inside the nested hierarchy (zero files uploaded into old root folders #60..#64!)
        assertEquals("Zero files should go to misplaced root #60", 0, mockServer.files.values.count { it.folderId == 60 })
        assertNotNull(
            "root_file.txt must be inside /SageSaveSync/WindWakerHD Plus",
            mockServer.files.values.firstOrNull { it.name == "root_file.txt" && it.folderId == nestedWw!!.id }
        )
        for (sub in listOf("save", "save1", "states", "user")) {
            val nestedSub = mockServer.folders.values.first { it.name == sub && it.parentId == nestedWw!!.id }
            assertNotNull(
                "slot_$sub.sav must be inside /SageSaveSync/WindWakerHD Plus/$sub",
                mockServer.files.values.firstOrNull { it.name == "slot_$sub.sav" && it.folderId == nestedSub.id }
            )
        }
        assertTrue("file-entries/move should have been invoked", mockServer.moveCallCount.get() >= 5)
    }

    @Test
    fun `when POST folders requires BeDrive folder hash for parent_id and returns 500 on numeric parent_id, discovers hash and nests cleanly`() = runBlocking {
        mockServer.requireHashParentMode = true
        mockServer.folders[51] = FakeFileJumpServer.FolderRec(51, "SageSaveSync", null, hash = "h_51")

        val client = FileJumpClient(context, baseUrl = mockServer.baseUrl)
        val engine = WifiDirectAndFileEngine(context)
        val vm = SyncViewModel(db.localSyncDao(), engine, client)
        client.saveApiTokenLocally("test_valid_token_123456")

        val localPairDir = File(tempRoot, "WindWaker HD Plus").apply { mkdirs() }
        val saveDir = File(localPairDir, "save").apply { mkdirs() }
        File(localPairDir, "config.ini").writeText("WW_HASH_CFG")
        File(saveDir, "slot1.gci").writeBytes("HASH_SAVE_DATA".toByteArray())

        val pair = SyncPair(
            id = engine.buildCanonicalPairId("WindWaker HD Plus"),
            name = "WindWaker HD Plus",
            localUri = localPairDir.absolutePath,
            targetType = SyncTargetType.HYBRID.name,
            conflictPolicy = ConflictPolicy.KEEP_MOST_RECENT.name,
            syncDirection = SyncDirection.TWO_WAY.name,
            autoSync = false,
            includeSubfolders = true
        )

        vm.syncSinglePairNow(pair)
        waitUntilSyncIdle(vm)

        val rootFolders = mockServer.folders.values.filter { it.deletedAt == null && it.parentId == null }
        assertEquals("Only SageSaveSync should exist at root: ${rootFolders.map { it.name }}", listOf("SageSaveSync"), rootFolders.map { it.name })

        val wwFolder = mockServer.folders.values.firstOrNull { it.name == "WindWaker HD Plus" && it.parentId == 51 }
        assertNotNull("WindWaker HD Plus must be nested inside SageSaveSync (#51) via hash (banner=${vm.bannerNotice.value})", wwFolder)

        val nestedSave = mockServer.folders.values.firstOrNull { it.name == "save" && it.parentId == wwFolder!!.id }
        assertNotNull("save subfolder must be nested inside WindWaker HD Plus via its returned hash", nestedSave)

        assertEquals("Both files must upload", 2, mockServer.getNonManifestFiles().size)
        assertNotNull(mockServer.files.values.firstOrNull { it.name == "slot1.gci" && it.folderId == nestedSave!!.id })
    }

    @Test
    fun `when SageSaveSync already has manifest file and GET folders by id returns 404, verifies move via BeDrive entries and unfiltered folders`() = runBlocking {
        mockServer.postFoldersAlwaysCreatesAtRootMode = true
        mockServer.disableGetFolderById = true
        mockServer.emptyFilteredFoldersMode = true
        mockServer.beDriveMoveEntriesResponse = true

        mockServer.folders[51] = FakeFileJumpServer.FolderRec(51, "SageSaveSync", null, hash = "h_51")
        // Pre-seed .sagesavesync_manifest.json inside SageSaveSync (#51) so /files?folder_id=51 is non-empty!
        mockServer.files[90] = FakeFileJumpServer.FileRec(
            id = 90,
            name = ".sagesavesync_manifest.json",
            folderId = 51,
            bytes = """{"pairs":[],"files":[],"devices":[]}""".toByteArray(),
            updatedAt = "2026-01-01T00:00:00Z"
        )

        val client = FileJumpClient(context, baseUrl = mockServer.baseUrl)
        val engine = WifiDirectAndFileEngine(context)
        val vm = SyncViewModel(db.localSyncDao(), engine, client)
        client.saveApiTokenLocally("test_valid_token_123456")

        val localPairDir = File(tempRoot, "WindWaker HD Plus").apply { mkdirs() }
        val statesDir = File(localPairDir, "states").apply { mkdirs() }
        File(localPairDir, "boot.ini").writeText("BOOT_OK")
        File(statesDir, "quick.sav").writeBytes("STATE_01".toByteArray())

        val pair = SyncPair(
            id = engine.buildCanonicalPairId("WindWaker HD Plus"),
            name = "WindWaker HD Plus",
            localUri = localPairDir.absolutePath,
            targetType = SyncTargetType.HYBRID.name,
            conflictPolicy = ConflictPolicy.KEEP_MOST_RECENT.name,
            syncDirection = SyncDirection.TWO_WAY.name,
            autoSync = false,
            includeSubfolders = true
        )

        vm.syncSinglePairNow(pair)
        waitUntilSyncIdle(vm)

        val wwFolder = mockServer.folders.values.firstOrNull { it.name == "WindWaker HD Plus" && it.parentId == 51 }
        assertNotNull("WindWaker HD Plus must be moved into SageSaveSync #51 (banner=${vm.bannerNotice.value})", wwFolder)

        val statesFolder = mockServer.folders.values.firstOrNull { it.name == "states" && it.parentId == wwFolder!!.id }
        assertNotNull("states subfolder must be moved into WindWaker HD Plus", statesFolder)

        assertEquals("Both files must upload", 2, mockServer.getNonManifestFiles().size)
        assertNotNull(mockServer.files.values.firstOrNull { it.name == "quick.sav" && it.folderId == statesFolder!!.id })
    }

    @Test
    fun `when file-entries move requires BeDrive v3 destination key and rejects destinationId with 422, moves cleanly into SageSaveSync`() = runBlocking {
        mockServer.postFoldersAlwaysCreatesAtRootMode = true
        mockServer.requireMoveDestinationKey = true
        mockServer.beDriveMoveEntriesResponse = true
        mockServer.folders[51] = FakeFileJumpServer.FolderRec(51, "SageSaveSync", null)

        val client = FileJumpClient(context, baseUrl = mockServer.baseUrl)
        val engine = WifiDirectAndFileEngine(context)
        val vm = SyncViewModel(db.localSyncDao(), engine, client)
        client.saveApiTokenLocally("test_valid_token_123456")

        val localPairDir = File(tempRoot, "WindWakerHD Plus").apply { mkdirs() }
        val userDir = File(localPairDir, "user").apply { mkdirs() }
        File(localPairDir, "meta.txt").writeText("META_OK")
        File(userDir, "profile.dat").writeBytes("PROFILE_01".toByteArray())

        val pair = SyncPair(
            id = engine.buildCanonicalPairId("WindWakerHD Plus"),
            name = "WindWakerHD Plus",
            localUri = localPairDir.absolutePath,
            targetType = SyncTargetType.HYBRID.name,
            conflictPolicy = ConflictPolicy.KEEP_MOST_RECENT.name,
            syncDirection = SyncDirection.TWO_WAY.name,
            autoSync = false,
            includeSubfolders = true
        )

        vm.syncSinglePairNow(pair)
        waitUntilSyncIdle(vm)

        val wwFolder = mockServer.folders.values.firstOrNull { it.name == "WindWakerHD Plus" && it.parentId == 51 }
        assertNotNull("WindWakerHD Plus must be moved via BeDrive destination key (banner=${vm.bannerNotice.value})", wwFolder)
        val userFolder = mockServer.folders.values.firstOrNull { it.name == "user" && it.parentId == wwFolder!!.id }
        assertNotNull("user subfolder must be moved inside WindWakerHD Plus", userFolder)
        assertEquals("Both files must upload", 2, mockServer.getNonManifestFiles().size)
    }

    @Test
    fun `when POST folders drops to root and move fails, falls back to BeDrive uploads relativePath auto-folder and removes marker`() = runBlocking {
        mockServer.postFoldersAlwaysCreatesAtRootMode = true
        mockServer.rejectAllMoveEndpoints = true
        mockServer.supportRelativePathUploads = true
        mockServer.folders[51] = FakeFileJumpServer.FolderRec(51, "SageSaveSync", null)

        val client = FileJumpClient(context, baseUrl = mockServer.baseUrl)
        val engine = WifiDirectAndFileEngine(context)
        val vm = SyncViewModel(db.localSyncDao(), engine, client)
        client.saveApiTokenLocally("test_valid_token_123456")

        val localPairDir = File(tempRoot, "WindWakerHD Plus").apply { mkdirs() }
        val saveDir = File(localPairDir, "save").apply { mkdirs() }
        File(localPairDir, "readme.txt").writeText("REL_PATH_OK")
        File(saveDir, "slot2.sav").writeBytes("SLOT_2_DATA".toByteArray())

        val pair = SyncPair(
            id = engine.buildCanonicalPairId("WindWakerHD Plus"),
            name = "WindWakerHD Plus",
            localUri = localPairDir.absolutePath,
            targetType = SyncTargetType.HYBRID.name,
            conflictPolicy = ConflictPolicy.KEEP_MOST_RECENT.name,
            syncDirection = SyncDirection.TWO_WAY.name,
            autoSync = false,
            includeSubfolders = true
        )

        vm.syncSinglePairNow(pair)
        waitUntilSyncIdle(vm)

        val rootFolders = mockServer.folders.values.filter { it.deletedAt == null && it.parentId == null }
        assertEquals("Root must stay clean with only SageSaveSync", listOf("SageSaveSync"), rootFolders.map { it.name })

        val wwFolder = mockServer.folders.values.firstOrNull { it.name == "WindWakerHD Plus" && it.parentId == 51 }
        assertNotNull("WindWakerHD Plus must be created inside SageSaveSync via relativePath (banner=${vm.bannerNotice.value})", wwFolder)

        val saveFolder = mockServer.folders.values.firstOrNull { it.name == "save" && it.parentId == wwFolder!!.id }
        assertNotNull("save subfolder must be created inside WindWakerHD Plus via relativePath", saveFolder)

        // Marker files (.sagesavesync_dir_init) must have been deleted cleanly!
        assertEquals(
            "Zero .sagesavesync_dir_init marker files should remain on server",
            0,
            mockServer.files.values.count { it.name == ".sagesavesync_dir_init" }
        )
        assertEquals("Both real files must upload", 2, mockServer.getNonManifestFiles().size)
        assertNotNull(mockServer.files.values.firstOrNull { it.name == "slot2.sav" && it.folderId == saveFolder!!.id })
    }

    /**
     * Lightweight in-process FileJump REST API v1 test server supporting:
     * - GET /api/v1/folders (paginated, optional parent_id / folder_id filter)
     * - GET /api/v1/folders/{id} (folder details)
     * - POST /api/v1/folders (name, parent_id / parentId / folder_id)
     * - PUT /api/v1/folders/{id} (update / move)
     * - DELETE /api/v1/folders/{id} (delete)
     * - POST /api/v1/file-entries/move (BeDrive move)
     * - POST /api/v1/uploads (BeDrive relativePath upload)
     * - GET /api/v1/files (paginated, folder_id filter)
     * - POST /api/v1/files (multipart file + folder_id, optional auto-numbering simulation)
     * - PUT /api/v1/files/{id} (rename)
     * - DELETE /api/v1/files/{id} (delete)
     * - GET /api/v1/files/{id}/download (binary download)
     */
    private class FakeFileJumpServer {
        data class FolderRec(
            val id: Int,
            val name: String,
            var parentId: Int?,
            val deletedAt: String? = null,
            val hash: String = "h_$id"
        )
        data class FileRec(val id: Int, var name: String, val folderId: Int?, val bytes: ByteArray, val updatedAt: String)

        private val nextId = AtomicInteger(100)
        val folders = ConcurrentHashMap<Int, FolderRec>()
        val files = ConcurrentHashMap<Int, FileRec>()
        val uploadPostCount = AtomicInteger(0)
        val nonManifestUploadCount = AtomicInteger(0)
        val moveCallCount = AtomicInteger(0)

        @Volatile var rejectPerPageParam: Boolean = false
        @Volatile var pageSize: Int = 100
        @Volatile var failAllFileUploadsWith500: Boolean = false
        @Volatile var bedriveStrictMode: Boolean = false
        @Volatile var folderIdOnlyCreateMode: Boolean = false
        @Volatile var postFoldersAlwaysCreatesAtRootMode: Boolean = false
        @Volatile var requireHashParentMode: Boolean = false
        @Volatile var disableGetFolderById: Boolean = false
        @Volatile var emptyFilteredFoldersMode: Boolean = false
        @Volatile var beDriveMoveEntriesResponse: Boolean = false
        @Volatile var requireMoveDestinationKey: Boolean = false
        @Volatile var rejectAllMoveEndpoints: Boolean = false
        @Volatile var supportRelativePathUploads: Boolean = false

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
                method == "GET" && path == "/drive/file-entries" && bedriveStrictMode -> {
                    val folderFilter = (query["folderId"] ?: query["parentIds"])?.toIntOrNull()
                    val folderEntries = folders.values
                        .filter { it.deletedAt == null }
                        .filter {
                            if (folderFilter == null || folderFilter == 0) it.parentId == null
                            else it.parentId == folderFilter
                        }
                        .map { f ->
                            JSONObject().apply {
                                put("id", f.id)
                                put("name", f.name)
                                put("parent_id", f.parentId ?: JSONObject.NULL)
                                put("type", "folder")
                                put("deleted_at", JSONObject.NULL)
                                put("updated_at", "2026-01-01T00:00:00Z")
                            }
                        }
                    val fileEntries = files.values
                        .filter {
                            if (folderFilter == null || folderFilter == 0) it.folderId == null
                            else it.folderId == folderFilter
                        }
                        .map { f ->
                            JSONObject().apply {
                                put("id", f.id)
                                put("name", f.name)
                                put("parent_id", f.folderId ?: JSONObject.NULL)
                                put("type", "file")
                                put("file_size", f.bytes.size)
                                put("deleted_at", JSONObject.NULL)
                                put("mime", "application/octet-stream")
                                put("updated_at", f.updatedAt)
                            }
                        }
                    val combined = folderEntries + fileEntries
                    val arr = JSONArray().apply { combined.forEach { put(it) } }
                    val resp = JSONObject().apply {
                        put(
                            "pagination",
                            JSONObject().apply {
                                put("data", arr)
                                put("current_page", 1)
                                put("last_page", 1)
                            }
                        )
                    }
                    sendJson(ex, 200, resp.toString())
                }

                method == "GET" && path == "/folders" -> {
                    val parentFilter = (query["parent_id"] ?: query["folder_id"] ?: query["parentId"])?.toIntOrNull()
                    if ((bedriveStrictMode || emptyFilteredFoldersMode) && parentFilter != null) {
                        // Simulate BeDrive/FileJump returning empty data for filtered /folders?parent_id=...
                        sendJson(ex, 200, """{"data":[],"current_page":1,"last_page":1}""")
                        return
                    }
                    val all = folders.values
                        .filter { if (parentFilter != null) it.parentId == parentFilter else true }
                        .sortedBy { it.id }
                    val page = (query["page"]?.toIntOrNull() ?: 1).coerceAtLeast(1)
                    val perPage = (query["per_page"]?.toIntOrNull() ?: pageSize).coerceAtMost(pageSize)
                    val totalPages = ((all.size + perPage - 1) / perPage).coerceAtLeast(1)
                    val slice = all.drop((page - 1) * perPage).take(perPage)
                    val arr = JSONArray()
                    slice.forEach { f ->
                        arr.put(
                            JSONObject().apply {
                                put("id", f.id)
                                put("name", f.name)
                                put("parent_id", f.parentId ?: JSONObject.NULL)
                                put("deleted_at", f.deletedAt ?: JSONObject.NULL)
                                put("hash", f.hash)
                                put("type", "folder")
                                put("updated_at", "2026-01-01T00:00:00Z")
                            }
                        )
                    }
                    val resp = JSONObject().apply {
                        put("data", arr)
                        put("current_page", page)
                        put("last_page", totalPages)
                    }
                    sendJson(ex, 200, resp.toString())
                }

                method == "GET" && path.startsWith("/folders/") -> {
                    if (disableGetFolderById) {
                        sendJson(ex, 404, """{"message":"Not found"}""")
                        return
                    }
                    val id = path.removePrefix("/folders/").toIntOrNull()
                    val rec = id?.let { folders[it] }
                    if (rec == null) {
                        sendJson(ex, 404, """{"message":"Not found"}""")
                    } else {
                        val resp = JSONObject().apply {
                            put(
                                "folder",
                                JSONObject().apply {
                                    put("id", rec.id)
                                    put("name", rec.name)
                                    put("parent_id", rec.parentId ?: JSONObject.NULL)
                                    put("hash", rec.hash)
                                }
                            )
                        }
                        sendJson(ex, 200, resp.toString())
                    }
                }

                method == "DELETE" && path.startsWith("/folders/") -> {
                    val id = path.removePrefix("/folders/").toIntOrNull()
                    if (id != null && folders.remove(id) != null) {
                        sendJson(ex, 200, """{"success":true}""")
                    } else {
                        sendJson(ex, 404, """{"message":"Not found"}""")
                    }
                }

                method == "POST" && path == "/file-entries/move" -> {
                    if (rejectAllMoveEndpoints) {
                        sendJson(ex, 405, """{"message":"Method Not Allowed"}""")
                        return
                    }
                    val bodyStr = ex.requestBody.readBytes().toString(Charsets.UTF_8)
                    val obj = JSONObject(bodyStr)
                    val idsArr = obj.optJSONArray("entryIds") ?: obj.optJSONArray("ids") ?: JSONArray()
                    val destId = if (requireMoveDestinationKey) {
                        if (obj.has("destination") && !obj.isNull("destination")) obj.optInt("destination") else null
                    } else {
                        when {
                            obj.has("destination") && !obj.isNull("destination") -> obj.optInt("destination")
                            obj.has("destinationId") && !obj.isNull("destinationId") -> obj.optInt("destinationId")
                            obj.has("destination_id") && !obj.isNull("destination_id") -> obj.optInt("destination_id")
                            obj.has("parentId") && !obj.isNull("parentId") -> obj.optInt("parentId")
                            else -> null
                        }
                    }
                    if (destId == null || idsArr.length() == 0) {
                        sendJson(ex, 422, """{"message":"The destination field is required."}""")
                        return
                    }
                    moveCallCount.incrementAndGet()
                    val movedEntries = JSONArray()
                    for (i in 0 until idsArr.length()) {
                        val entryId = idsArr.optInt(i, -1)
                        folders[entryId]?.let { rec ->
                            rec.parentId = destId
                            movedEntries.put(
                                JSONObject().apply {
                                    put("id", rec.id)
                                    put("name", rec.name)
                                    put("parent_id", rec.parentId ?: JSONObject.NULL)
                                    put("hash", rec.hash)
                                }
                            )
                        }
                    }
                    if (beDriveMoveEntriesResponse) {
                        val destRec = folders[destId]
                        val resp = JSONObject().apply {
                            put("entries", movedEntries)
                            put(
                                "destination",
                                JSONObject().apply {
                                    put("id", destId)
                                    put("name", destRec?.name ?: "")
                                }
                            )
                            put("status", "success")
                        }
                        sendJson(ex, 200, resp.toString())
                    } else {
                        sendJson(ex, 200, """{"status":"success"}""")
                    }
                }

                method == "POST" && path == "/uploads" && supportRelativePathUploads -> {
                    val contentType = ex.requestHeaders.getFirst("Content-Type").orEmpty()
                    val rawBody = ex.requestBody.readBytes()
                    val parsed = parseMultipart(contentType, rawBody)
                    var currentParent = parsed.fields["parentId"]?.toIntOrNull()
                    val relPath = parsed.fields["relativePath"].orEmpty().trim('/')
                    val parts = relPath.split("/").filter { it.isNotBlank() }
                    val dirSegments = if (parts.size > 1) parts.dropLast(1) else emptyList()
                    for (seg in dirSegments) {
                        val existing = folders.values.firstOrNull {
                            it.deletedAt == null && it.parentId == currentParent && it.name.equals(seg, ignoreCase = true)
                        }
                        currentParent = if (existing != null) {
                            existing.id
                        } else {
                            val created = FolderRec(nextId.incrementAndGet(), seg, currentParent)
                            folders[created.id] = created
                            created.id
                        }
                    }
                    val fileName = parts.lastOrNull() ?: parsed.fileName ?: "uploaded.bin"
                    val rec = FileRec(
                        id = nextId.incrementAndGet(),
                        name = fileName,
                        folderId = currentParent,
                        bytes = parsed.fileBytes ?: ByteArray(0),
                        updatedAt = "2026-01-01T00:00:00Z"
                    )
                    files[rec.id] = rec
                    val resp = JSONObject().apply {
                        put("status", "success")
                        put(
                            "fileEntry",
                            JSONObject().apply {
                                put("id", rec.id)
                                put("name", rec.name)
                                put("parent_id", rec.folderId ?: JSONObject.NULL)
                                put("file_size", rec.bytes.size)
                            }
                        )
                    }
                    sendJson(ex, 201, resp.toString())
                }

                method == "POST" && path == "/file-entries/delete" -> {
                    val bodyStr = ex.requestBody.readBytes().toString(Charsets.UTF_8)
                    val obj = JSONObject(bodyStr)
                    val idsArr = obj.optJSONArray("entryIds") ?: obj.optJSONArray("ids") ?: JSONArray()
                    for (i in 0 until idsArr.length()) {
                        val id = idsArr.optInt(i, -1)
                        folders.remove(id)
                        files.remove(id)
                    }
                    sendJson(ex, 200, """{"status":"success"}""")
                }

                method == "POST" && path == "/folders" -> {
                    val contentType = ex.requestHeaders.getFirst("Content-Type").orEmpty()
                    val rawBytes = ex.requestBody.readBytes()
                    val obj = when {
                        contentType.contains("multipart/form-data", ignoreCase = true) -> {
                            val parsed = parseMultipart(contentType, rawBytes)
                            JSONObject().apply {
                                parsed.fields.forEach { (k, v) -> put(k, v) }
                            }
                        }
                        contentType.contains("application/x-www-form-urlencoded", ignoreCase = true) -> {
                            val pairs = parseQuery(rawBytes.toString(Charsets.UTF_8))
                            JSONObject().apply {
                                pairs.forEach { (k, v) ->
                                    put(k, java.net.URLDecoder.decode(v, "UTF-8"))
                                }
                            }
                        }
                        else -> JSONObject(rawBytes.toString(Charsets.UTF_8))
                    }
                    val name = obj.optString("name", "").trim()
                    if (bedriveStrictMode) {
                        // Simulate BeDrive throwing HTTP 500 when parent_id or folder_id is sent instead of pure parentId
                        if (obj.has("parent_id") || obj.has("folder_id")) {
                            sendJson(ex, 500, """{"message":"Server Error"}""")
                            return
                        }
                    }
                    if (folderIdOnlyCreateMode && obj.has("parent_id")) {
                        sendJson(ex, 500, """{"message":"Server Error"}""")
                        return
                    }
                    if (requireHashParentMode && obj.has("parent_id") && !obj.isNull("parent_id")) {
                        val rawParent = obj.opt("parent_id")?.toString()?.trim().orEmpty()
                        if (rawParent.toIntOrNull() != null) {
                            sendJson(ex, 500, """{"message":"Server Error"}""")
                            return
                        }
                    }
                    val parentId = when {
                        postFoldersAlwaysCreatesAtRootMode -> null
                        requireHashParentMode -> {
                            val rawParent = listOf("parent_id", "parentId")
                                .firstOrNull { obj.has(it) && !obj.isNull(it) }
                                ?.let { obj.opt(it)?.toString()?.trim() }
                            folders.values.firstOrNull { it.hash == rawParent }?.id
                        }
                        folderIdOnlyCreateMode -> {
                            if (obj.has("folder_id") && !obj.isNull("folder_id")) obj.optInt("folder_id") else null
                        }
                        else -> {
                            when {
                                obj.has("parentId") && !obj.isNull("parentId") -> obj.optInt("parentId")
                                obj.has("parent_id") && !obj.isNull("parent_id") -> obj.optInt("parent_id")
                                else -> null
                            }
                        }
                    }
                    if (parentId != null && folders[parentId]?.deletedAt != null) {
                        sendJson(ex, 500, """{"message":"Server Error"}""")
                        return
                    }
                    val existing = folders.values.firstOrNull {
                        it.deletedAt == null && it.parentId == parentId && it.name.equals(name, ignoreCase = true)
                    }
                    if (existing != null && !postFoldersAlwaysCreatesAtRootMode) {
                        val errCode = if (bedriveStrictMode) 500 else 422
                        sendJson(ex, errCode, """{"message":"Server Error"}""")
                        return
                    }
                    val created = FolderRec(nextId.incrementAndGet(), name, parentId)
                    folders[created.id] = created
                    val resp = JSONObject().apply {
                        put(
                            "folder",
                            JSONObject().apply {
                                put("id", created.id)
                                put("name", created.name)
                                put("parent_id", created.parentId ?: JSONObject.NULL)
                                put("hash", created.hash)
                            }
                        )
                    }
                    sendJson(ex, 201, resp.toString())
                }

                method == "GET" && path == "/files" -> {
                    val folderFilter = query["folder_id"]?.toIntOrNull()
                    if (bedriveStrictMode && folderFilter != null) {
                        sendJson(ex, 200, """{"data":[],"current_page":1,"last_page":1}""")
                        return
                    }
                    val all = files.values
                        .filter { if (folderFilter != null) it.folderId == folderFilter else true }
                        .sortedBy { it.id }
                    val page = (query["page"]?.toIntOrNull() ?: 1).coerceAtLeast(1)
                    val perPage = (query["per_page"]?.toIntOrNull() ?: pageSize).coerceAtMost(pageSize)
                    val totalPages = ((all.size + perPage - 1) / perPage).coerceAtLeast(1)
                    val slice = all.drop((page - 1) * perPage).take(perPage)
                    val arr = JSONArray()
                    slice.forEach { f ->
                        arr.put(
                            JSONObject().apply {
                                put("id", f.id)
                                put("name", f.name)
                                put("parent_id", JSONObject.NULL) // Intentional test for dual parent_id:null + folder_id:X!
                                put("folder_id", f.folderId ?: JSONObject.NULL)
                                put("size", f.bytes.size)
                                put("mime_type", "application/octet-stream")
                                put("updated_at", f.updatedAt)
                            }
                        )
                    }
                    val resp = JSONObject().apply {
                        put("data", arr)
                        put("current_page", page)
                        put("last_page", totalPages)
                    }
                    sendJson(ex, 200, resp.toString())
                }

                method == "POST" && path == "/files" -> {
                    val contentType = ex.requestHeaders.getFirst("Content-Type").orEmpty()
                    val rawBody = ex.requestBody.readBytes()
                    if (failAllFileUploadsWith500) {
                        sendJson(ex, 500, """{"message":"Simulated FileJump storage error"}""")
                        return
                    }
                    val parsed = parseMultipart(contentType, rawBody)
                    if (bedriveStrictMode && !parsed.fields.containsKey("parentId")) {
                        sendJson(ex, 500, """{"message":"Server Error"}""")
                        return
                    }
                    val folderId = (parsed.fields["folder_id"] ?: parsed.fields["parentId"])?.toIntOrNull()
                    var fileName = parsed.fileName ?: "uploaded.bin"
                    val fileBytes = parsed.fileBytes ?: ByteArray(0)

                    // Simulate FileJump auto-numbering if duplicate name still exists in folder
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
                    val resp = JSONObject().apply {
                        put(
                            "data",
                            JSONObject().apply {
                                put("id", rec.id)
                                put("name", rec.name)
                                put("folder_id", rec.folderId ?: JSONObject.NULL)
                                put("size", rec.bytes.size)
                            }
                        )
                    }
                    sendJson(ex, 201, resp.toString())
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
                        val newName = body.optString("name", rec.name)
                        rec.name = newName
                        sendJson(ex, 200, """{"data":{"id":${rec.id},"name":"${rec.name}"}}""")
                    }
                }

                method == "GET" && path.startsWith("/files/") && path.endsWith("/download") -> {
                    val id = path.removePrefix("/files/").removeSuffix("/download").toIntOrNull()
                    val rec = id?.let { files[it] }
                    if (rec == null) {
                        sendJson(ex, 404, """{"message":"Not found"}""")
                    } else {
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
                var contentStart = headerEnd + 4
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
