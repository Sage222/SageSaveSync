const {
  initializeTestEnvironment,
  assertFails,
  assertSucceeds,
} = require("@firebase/rules-unit-testing");
const { test, before, after, beforeEach } = require("node:test");
const fs = require("node:fs");

let testEnv;
const PROJECT_ID = process.env.GCP_PROJECT || "demo-no-project";
const ALICE_UID = "alice_123";
const BOB_UID = "bob_456";

const [emulatorHost, emulatorPortStr] = (
  process.env.FIRESTORE_EMULATOR_HOST || "127.0.0.1:8085"
).split(":");
const emulatorPort = parseInt(emulatorPortStr, 10);

before(async () => {
  const rules = fs.readFileSync("./firestore.rules", "utf8");
  testEnv = await initializeTestEnvironment({
    projectId: PROJECT_ID,
    firestore: {
      rules,
      host: emulatorHost,
      port: emulatorPort,
    },
  });
});

after(async () => {
  if (testEnv) {
    await testEnv.cleanup();
  }
});

beforeEach(async () => {
  if (testEnv) {
    await testEnv.clearFirestore();
  }
});

test("Unauthenticated user cannot read or write any SyncPulse collections", async () => {
  const unauthDb = testEnv.unauthenticatedContext().firestore();
  const now = new Date(Date.now() - 1000);

  await assertFails(
    unauthDb.collection("users").doc(ALICE_UID).collection("sync_pairs").get()
  );
  await assertFails(
    unauthDb
      .collection("users")
      .doc(ALICE_UID)
      .collection("sync_pairs")
      .doc("pair_1")
      .set({
        userId: ALICE_UID,
        name: "Documents",
        localUri: "content://com.android.externalstorage.documents/tree/primary%3ADocuments",
        targetType: "HYBRID",
        conflictPolicy: "KEEP_MOST_RECENT",
        syncDirection: "TWO_WAY",
        autoSync: true,
        includeSubfolders: true,
        fileCount: 3,
        totalBytes: 12040,
        lastSyncStatus: "IDLE",
        lastSyncedDeviceName: "Pixel 9 Pro",
        createdAt: now,
        updatedAt: now,
      })
  );
});

test("Authenticated owner: SyncPair create, partial update, list, and shadow update rejection", async () => {
  const aliceDb = testEnv.authenticatedContext(ALICE_UID).firestore();
  const created = new Date(Date.now() - 10000);
  const pairRef = aliceDb
    .collection("users")
    .doc(ALICE_UID)
    .collection("sync_pairs")
    .doc("pair_1");

  await assertSucceeds(
    pairRef.set({
      userId: ALICE_UID,
      name: "Work Vault",
      localUri: "internal://workspace/work_vault",
      targetType: "HYBRID",
      conflictPolicy: "KEEP_MOST_RECENT",
      syncDirection: "TWO_WAY",
      autoSync: true,
      includeSubfolders: true,
      fileCount: 4,
      totalBytes: 4096,
      lastSyncStatus: "SYNCED",
      lastSyncedDeviceName: "Pixel 9 Pro",
      createdAt: created,
      updatedAt: created,
    })
  );

  // Partial update mirroring SyncCloudRepository.updateSyncPair
  await assertSucceeds(
    pairRef.update({
      conflictPolicy: "KEEP_MOST_RECENT",
      fileCount: 5,
      totalBytes: 8192,
      lastSyncStatus: "CONFLICT_RESOLVED",
      lastSyncedDeviceName: "Galaxy Tab S10",
      updatedAt: new Date(Date.now() - 1000),
    })
  );

  // Reject shadow field injection
  await assertFails(
    pairRef.update({
      isAdmin: true,
      updatedAt: new Date(Date.now() - 500),
    })
  );

  // Reject immutable createdAt modification
  await assertFails(
    pairRef.update({
      createdAt: new Date(Date.now() - 500),
      updatedAt: new Date(Date.now() - 500),
    })
  );

  // Reject @DocumentId "id" key in body
  await assertFails(
    aliceDb
      .collection("users")
      .doc(ALICE_UID)
      .collection("sync_pairs")
      .doc("pair_2")
      .set({
        id: "pair_2",
        userId: ALICE_UID,
        name: "Bad ID Pair",
        localUri: "internal://workspace/bad",
        targetType: "CLOUD",
        conflictPolicy: "KEEP_MOST_RECENT",
        syncDirection: "TWO_WAY",
        autoSync: false,
        includeSubfolders: false,
        fileCount: 0,
        totalBytes: 0,
        lastSyncStatus: "IDLE",
        lastSyncedDeviceName: "Pixel",
        createdAt: created,
        updatedAt: created,
      })
  );

  // List user-scoped subcollection
  await assertSucceeds(
    aliceDb.collection("users").doc(ALICE_UID).collection("sync_pairs").get()
  );
});

test("Authenticated owner: CloudSyncFile create and Keep Most Recent update succeed", async () => {
  const aliceDb = testEnv.authenticatedContext(ALICE_UID).firestore();
  const created = new Date(Date.now() - 10000);
  const fileRef = aliceDb
    .collection("users")
    .doc(ALICE_UID)
    .collection("cloud_files")
    .doc("file_notes_1");

  await assertSucceeds(
    fileRef.set({
      userId: ALICE_UID,
      pairId: "pair_1",
      relativePath: "roadmap_2026.md",
      fileName: "roadmap_2026.md",
      mimeType: "text/markdown",
      sizeBytes: 512,
      lastModifiedEpochMs: 1764390000000,
      sha256Hash: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
      sourceDeviceId: "dev_pixel_9",
      sourceDeviceName: "Pixel 9 Pro",
      contentPreview: "# Product Roadmap\n- Keep most recent file sync",
      version: 1,
      createdAt: created,
      updatedAt: created,
    })
  );

  await assertSucceeds(
    fileRef.update({
      sizeBytes: 640,
      lastModifiedEpochMs: 1764395000000,
      sha256Hash: "a1b2c3d498fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b999",
      sourceDeviceId: "dev_tab_s10",
      sourceDeviceName: "Galaxy Tab S10",
      contentPreview: "# Product Roadmap\n- Updated on tablet (most recent wins)",
      version: 2,
      updatedAt: new Date(Date.now() - 1000),
    })
  );
});

test("Authenticated owner: CloudSyncLog and SyncDevice create and list succeed, cross-user Bob denied", async () => {
  const aliceDb = testEnv.authenticatedContext(ALICE_UID).firestore();
  const bobDb = testEnv.authenticatedContext(BOB_UID).firestore();
  const created = new Date(Date.now() - 10000);

  await assertSucceeds(
    aliceDb
      .collection("users")
      .doc(ALICE_UID)
      .collection("sync_logs")
      .doc("log_1")
      .set({
        userId: ALICE_UID,
        pairId: "pair_1",
        pairName: "Work Vault",
        level: "CONFLICT",
        transport: "CLOUD",
        action: "KEEP_MOST_RECENT_WIN",
        fileName: "roadmap_2026.md",
        details: "Kept newer revision from Galaxy Tab S10 (1764395000000 > 1764390000000)",
        deviceName: "Galaxy Tab S10",
        bytesTransferred: 640,
        createdAt: created,
        updatedAt: created,
      })
  );

  await assertSucceeds(
    aliceDb
      .collection("users")
      .doc(ALICE_UID)
      .collection("devices")
      .doc("dev_pixel_9")
      .set({
        userId: ALICE_UID,
        deviceName: "Pixel 9 Pro",
        deviceModel: "Google Pixel 9 Pro",
        transportMode: "CLOUD_AND_P2P",
        ipAddress: "192.168.49.1",
        online: true,
        syncedFilesCount: 12,
        createdAt: created,
        updatedAt: created,
      })
  );

  // Cross-user isolation: Bob cannot read or modify Alice's data
  await assertFails(
    bobDb.collection("users").doc(ALICE_UID).collection("sync_pairs").get()
  );
  await assertFails(
    bobDb
      .collection("users")
      .doc(ALICE_UID)
      .collection("cloud_files")
      .doc("file_notes_1")
      .get()
  );
  await assertFails(
    bobDb
      .collection("users")
      .doc(ALICE_UID)
      .collection("sync_logs")
      .doc("log_1")
      .delete()
  );

  // Multi-chunk binary file storage in /users/{userId}/file_chunks/{chunkId}
  const chunkRef = aliceDb
    .collection("users")
    .doc(ALICE_UID)
    .collection("file_chunks")
    .doc("file_notes_1_chunk_0");

  await assertSucceeds(
    chunkRef.set({
      userId: ALICE_UID,
      fileDocId: "file_notes_1",
      pairId: "pair_1",
      chunkIndex: 0,
      totalChunks: 2,
      base64Data: "U2FnZVNhdmVTeW5jQmluYXJ5Q2h1bmsw",
      sha256Hash: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
      createdAt: created,
      updatedAt: created,
    })
  );

  await assertSucceeds(chunkRef.get());
  await assertFails(
    bobDb
      .collection("users")
      .doc(ALICE_UID)
      .collection("file_chunks")
      .doc("file_notes_1_chunk_0")
      .get()
  );

  // Owner-only FileJump settings in /users/{userId}/settings/filejump
  const settingRef = aliceDb
    .collection("users")
    .doc(ALICE_UID)
    .collection("settings")
    .doc("filejump");

  await assertSucceeds(
    settingRef.set({
      userId: ALICE_UID,
      fileJumpApiToken: "fj_live_token_example_123",
      rootFolderName: "SageSaveSync",
      syncTokenAcrossDevices: true,
      createdAt: created,
      updatedAt: created,
    })
  );

  await assertSucceeds(settingRef.get());
  await assertFails(
    bobDb
      .collection("users")
      .doc(ALICE_UID)
      .collection("settings")
      .doc("filejump")
      .get()
  );
});
