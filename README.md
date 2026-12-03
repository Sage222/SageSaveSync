# SageSaveSync — Multi-Device Android Folder & Game Save Synchronizer

**SageSaveSync** is a native Android (Kotlin + Jetpack Compose) folder and game-save synchronization app styled in a dark Material 3 interface (`#131314` / `#1E1F20`). It synchronizes folders—including deep nested subfolder hierarchies and large binary save files—across multiple Android phones and tablets at the **exact same Internal Storage path** (`/storage/emulated/0/<RelativePath>`) using **FileJump Cloud Storage** (flat `/SageSaveSync` versioned ZIP archives) plus optional **Wi-Fi Direct / LAN P2P** socket transfers.

---

## Direct APK Download

Install the pre-built APK directly onto each Android device:

- **[Download SageSaveSync.apk (Root Direct Link)](./SageSaveSync.apk)**
- **[Download releases/SageSaveSync.apk (Releases Directory)](./releases/SageSaveSync.apk)**

> **Requirements:** Android 7.0+ (`minSdk 24`, `targetSdk 36`). No Google account or Firebase login is required—only your FileJump API Bearer Token.

---

## Table of Contents

1. [Key Features](#key-features)
2. [User Guide](#user-guide)
   - [Initial Setup on Device 1](#1-initial-setup-on-device-1)
   - [Adding Device 2 (Zero Manual Path Mapping)](#2-adding-device-2-zero-manual-path-mapping)
   - [How Versioned ZIP Sync & Merge Extraction Work](#3-how-versioned-zip-sync--merge-extraction-work)
   - [Keeping Your Tablet Awake During Large Uploads](#4-keeping-your-tablet-awake-during-large-uploads)
   - [Conflict Policies & Sync Directions](#5-conflict-policies--sync-directions)
   - [App Tabs Overview](#6-app-tabs-overview)
   - [Troubleshooting](#7-troubleshooting)
3. [Technical Architecture](#technical-architecture)
   - [Project Structure](#project-structure)
   - [Versioned ZIP-Bundle Sync Engine](#versioned-zip-bundle-sync-engine)
   - [Content Fingerprinting & 3-Way Version Decision Matrix](#content-fingerprinting--3-way-version-decision-matrix)
   - [FileJump REST API v1 & Manifest Schema](#filejump-rest-api-v1--manifest-schema)
   - [Keep-Awake Foreground Service (`SyncKeepAwakeService`)](#keep-awake-foreground-service-synckeepawakeservice)
   - [Local Storage, Wi-Fi Direct P2P, & Security](#local-storage-wi-fi-direct-p2p--security)
   - [Android Permissions](#android-permissions)
   - [Build, Dependencies, & Automated Tests](#build-dependencies--automated-tests)

---

## Key Features

- **Versioned ZIP-Bundle Sync in Flat `/SageSaveSync`:** Compresses each synced folder locally with fast streaming compression (`Deflater.BEST_SPEED`), preserves all nested subdirectories, empty folders, and file timestamps, and uploads a single versioned `.zip` directly into FileJump's `/SageSaveSync` folder—eliminating FileJump subfolder creation/move API errors.
- **Exact Cross-Device Path Mirroring:** Every synced folder auto-extracts onto Device 2 at the exact same Android Internal Storage path (for example, `/storage/emulated/0/WindWakerHD Plus` or `/storage/emulated/0/RetroArch/saves`).
- **Smart Latest-Version Tracking & Zero Redundant Transfers:** Content-based SHA-256 folder fingerprinting and per-device sync baselines detect unchanged folders and skip them with `0 MB` transferred. Superseded older `.zip` versions are automatically deleted from FileJump after each new version commits.
- **Safe Merge Extraction:** Downloading a newer ZIP overwrites matching files from the archive while keeping any extra local-only files on the device untouched.
- **Manual Sync Control with Live Progress & Cancel:** Nothing uploads or downloads unexpectedly in the background. Tap **Sync Now** or **Sync All** to see live stage labels (`Scanning`, `Zipping`, `Uploading ZIP`, `Downloading ZIP`, `Extracting`), MB transferred, and percentage progress—with an instant **Cancel Sync** button in both the app and notification shade.
- **Screen-Off & Tablet Keep-Awake Protection:** Active syncs run inside an Android `dataSync` Foreground Service with a live status-bar progress notification, `FLAG_KEEP_SCREEN_ON` while visible, a CPU `PARTIAL_WAKE_LOCK`, and a high-performance `WifiLock` so large uploads finish reliably even if the screen turns off or you switch apps.
- **Wi-Fi Direct & Local LAN Socket Transfer:** Optional peer-to-peer TCP socket sync (`port 8988`) for direct device-to-device transfer on the same network.
- **Full Audit Log & Export:** Every scan, zip, upload, download, extraction, conflict, cancellation, and error is persisted locally in Room (`local_sync_logs`) with level/transport filters, search, and plain-text export.

---

## User Guide

### 1. Initial Setup on Device 1

1. **Install the APK** (`SageSaveSync.apk`) on your Android phone or tablet.
2. **Grant "Manage All Files" Permission:**
   - On first launch, tap **Grant All Files Access** and toggle **Allow access to manage all files** for SageSaveSync.
   - This is required so SageSaveSync can read and write exact paths inside `/storage/emulated/0/...`.
3. **Enter Your FileJump API Token:**
   - Tap the **Settings (Gear)** icon in the top bar (or **Set API Key** on the status card).
   - Paste your **FileJump API Bearer Token** (generated in **FileJump → Account Settings → API**).
   - Tap **Save & Connect FileJump**. SageSaveSync verifies your token and creates/verifies the `/SageSaveSync` folder in your FileJump account. Your token is stored only in private device preferences and is never compiled into the APK.
4. **Add Folders to Sync:**
   - Tap **Add Folder**, pick any folder on Internal Storage (e.g., `WindWakerHD Plus`, `DOS Games`, `RetroArch/saves`), choose your **Conflict Policy** and **Sync Direction**, and save.
5. **Run Your First Sync:**
   - Tap **Sync Now** on a folder card or **Sync All** in the top bar.
   - On Android 13+, tap **Allow** when prompted for notifications so you can monitor live upload/download progress from the status bar or lock screen.

### 2. Adding Device 2 (Zero Manual Path Mapping)

1. Install `SageSaveSync.apk` on Device 2 and grant **Manage All Files** access.
2. Open **Settings (Gear)**, enter the **same FileJump API Token**, and tap **Save & Connect FileJump**.
3. Tap **Sync All** (or **Sync Now** on any discovered folder card).
4. SageSaveSync automatically reads `.sagesavesync_manifest.json` from `/SageSaveSync`, discovers every synced folder and its latest ZIP version (`v1`, `v2`, ...), downloads the latest `.zip`, creates the exact matching `/storage/emulated/0/<RelativePath>` directory structure, and merge-extracts all files and subfolders.

| Local Path on Device 1 & Device 2 | Stored Flat in FileJump `/SageSaveSync/` |
| :--- | :--- |
| `/storage/emulated/0/WindWakerHD Plus/...` | `WindWakerHD_Plus__<hash>_v1.zip` |
| `/storage/emulated/0/DOS Games/...` | `DOS_Games__<hash>_v2.zip` |
| `/storage/emulated/0/RetroArch/saves/...` | `RetroArch_saves__<hash>_v5.zip` |
| *(Cross-device index & version tracker)* | `.sagesavesync_manifest.json` |

### 3. How Versioned ZIP Sync & Merge Extraction Work

- **Only the Latest Version Lives in FileJump:** When Device 1 uploads `v2` of a folder, SageSaveSync first uploads `*_v2.zip`, then atomically commits `.sagesavesync_manifest.json` pointing to `v2`, and finally deletes `*_v1.zip`. If an upload fails or is canceled mid-way, `v1` and the manifest remain completely intact.
- **Automatic Latest-Version Detection:** When Device 2 syncs, it compares the cloud manifest's `archiveVersion` and `archiveFingerprint` against its own saved baseline. If Device 2 is already on `v2` and no local files changed, it skips immediately with `0 MB` transferred.
- **Extra Local Files Are Preserved:** When extracting a newer ZIP onto Device 2, matching files from the ZIP overwrite the local copies, while any extra local files that aren't in the ZIP remain untouched. After extraction, Device 2 records its post-extract fingerprint so those extra local files will **not** trigger a false re-upload unless you later modify files locally.
- **Temporary Cache Cleanup:** Temporary `.zip` files built for upload or downloaded for extraction live inside the app's private cache directory and are always deleted automatically when sync finishes, fails, or is canceled (plus any leftovers from an OS crash are swept on next app start).

### 4. Keeping Your Tablet Awake During Large Uploads

- **While SageSaveSync is on screen:** The app automatically sets `FLAG_KEEP_SCREEN_ON` for the duration of an active sync and clears it as soon as the sync finishes or is canceled.
- **If you press the power button or switch apps:** `SyncKeepAwakeService` runs as an Android `dataSync` Foreground Service holding both a CPU `PARTIAL_WAKE_LOCK` and a `WifiManager.WifiLock`, displaying a live progress notification (`Stage • Folder`, percentage bar, and MB status) with a **Cancel Sync** button right in the notification shade.
- **Recommended Tablet Tip (Samsung / Xiaomi / Lenovo / OnePlus):** For very large multi-GB folders, also set **Settings → Apps → SageSaveSync → Battery → Unrestricted** so aggressive vendor battery managers do not throttle background Wi-Fi after extended screen-off periods.

### 5. Conflict Policies & Sync Directions

Each synced folder pair can be configured independently:

| Conflict Policy | Behavior When Both Local & Cloud Changed Offline |
| :--- | :--- |
| **Keep Most Recent File** *(Default)* | Compares the local folder's newest file modification time against the cloud archive timestamp (`+2s` tolerance). The strictly newer side wins; ties favor the cloud archive. |
| **This Device Always Wins** | Packages and uploads this device's folder as the next version (`vN+1`). |
| **Keep Both (Rename Conflict Copy)** | Before extracting the cloud ZIP, backs up conflicting local files alongside the originals with a `conflict_<DeviceName>` suffix, then extracts the cloud version. |

| Sync Direction | Behavior |
| :--- | :--- |
| **Two-Way Sync** *(Default)* | Uploads newer local changes as `vN+1` and downloads newer cloud versions automatically. |
| **Upload to FileJump Only** | Only packages and uploads local changes; never overwrites local files from cloud. |
| **Download from FileJump Only** | Only downloads and extracts cloud versions; never uploads local modifications. |

### 6. App Tabs Overview

- **Folders:** Manage folder pairs, view latest ZIP version badges (`vN ZIP`) and archive sizes, adjust conflict policies, trigger **Sync All** / per-folder **Sync Now**, monitor live progress, or tap **Cancel Sync**.
- **Files:** Inspect cached local and cloud file metadata for any synced folder pair and edit/test file revisions.
- **Wi-Fi Direct:** Discover nearby Wi-Fi Direct peers, host a local TCP socket listener (`port 8988`), or push a folder directly to a peer IP.
- **Activity Log:** Searchable, filterable (`INFO`, `SUCCESS`, `CONFLICT`, `WARN`, `ERROR` / `CLOUD`, `WIFI_DIRECT`, `LOCAL_ENGINE`) audit log with one-tap report export and clear controls.

### 7. Troubleshooting

- **FileJump Connection / Auth Error:** Open **Settings**, re-paste your FileJump API Bearer Token (no extra spaces or quotes), and tap **Save & Connect FileJump**.
- **Insufficient Storage Space Error:** Before zipping or downloading, SageSaveSync checks free space in the app's cache partition (requiring estimated ZIP size + 8 MB headroom). Free up internal storage on the device and retry.
- **Android 11+ `Android/data` Restrictions:** On Android 11–16, the OS restricts direct POSIX access to `/storage/emulated/0/Android/data/<other.app>` even with `MANAGE_EXTERNAL_STORAGE`. Standard Internal Storage folders (e.g., `/storage/emulated/0/RetroArch`, `/storage/emulated/0/WindWakerHD Plus`, `/storage/emulated/0/Documents/...`) work directly with full speed.
- **Uploads Interrupted on Aggressive OEM Tablets:** Grant the **Notifications** permission when prompted and set SageSaveSync's battery usage to **Unrestricted** in Android App Info.

---

## Technical Architecture

SageSaveSync follows an **MVVM** architecture with **Jetpack Compose (Material 3)**, **Kotlin Coroutines & `StateFlow`**, **OkHttp 4**, **Room**, and an explicit Android **`dataSync` Foreground Service**.

### Project Structure

```text
app/src/main/
├── AndroidManifest.xml                       # Permissions, singleTop MainActivity, dataSync SyncKeepAwakeService
├── res/values/strings.xml                    # App strings & foreground notification channel/action strings
└── java/com/example/
    ├── MainActivity.kt                       # Adaptive Scaffold (NavigationBar / NavigationRail), Manage All Files prompt,
    │                                         # FLAG_KEEP_SCREEN_ON during active sync, POST_NOTIFICATIONS runtime launcher
    ├── sync/
    │   └── SyncKeepAwakeService.kt           # dataSync Foreground Service, PARTIAL_WAKE_LOCK, WifiLock, live progress notification & Cancel action
    ├── data/
    │   ├── FirestoreModels.kt                # Domain models: SyncPair (with archive* fields), CloudSyncFile, CloudSyncLog, SyncDevice, enums, UiState
    │   ├── ZipArchiveEngine.kt               # Streaming BEST_SPEED ZIP creation, Zip-Slip-safe merge extraction, SHA-256 folder snapshots, LocalSyncBaseline prefs
    │   ├── FileJumpClient.kt                 # FileJump REST API v1 client (OkHttp), flat /SageSaveSync ops, manifest sync, stale ZIP cleanup, cancellation
    │   ├── WifiDirectAndFileEngine.kt        # Local storage scanning (POSIX + SAF), canonical path normalization, SHA-256 hashing, Wi-Fi Direct & TCP P2P (port 8988)
    │   └── LocalSyncDatabase.kt              # Room DB ("syncpulse_local.db"): local_sync_logs & local_watched_files
    └── ui/
        ├── SyncViewModel.kt                  # Single-flight Mutex sync orchestrator, 4-stage ZIP sync state machine, keep-awake & notification forwarding
        ├── SyncDashboardScreen.kt            # Folders tab, live progress card with stage label & Cancel button, Add Folder & Settings dialogs
        ├── WifiDirectAndLogsScreens.kt       # File Explorer tab, Wi-Fi Direct P2P tab, Activity Audit Logs tab
        ├── AuthScreen.kt                     # Legacy auth screen helpers
        └── theme/                            # Material 3 Dark Theme (#131314 / #1E1F20), Typography, Shapes

app/src/test/java/com/example/
└── FileJumpSyncIntegrationTest.kt            # 7 end-to-end Robolectric + in-process Mock FileJump HTTP server integration tests
```

### Versioned ZIP-Bundle Sync Engine

To avoid FileJump's server-side quirks with nested subfolder creation and moves, SageSaveSync stores **all** cloud artifacts flat inside the single `/SageSaveSync` root directory:

1. **Deterministic Archive Naming (`ZipArchiveEngine`):**
   - Prefix: `<SanitizedRelativePathSlug>__<first-8-hex-of-sha256(pairId)>` (e.g., `WindWakerHD_Plus__9f3a1c2d`).
   - Versioned filename: `<Prefix>_v<N>.zip` (e.g., `WindWakerHD_Plus__9f3a1c2d_v3.zip`).
   - Uploading a new version never collides with `v(N-1)` and prevents FileJump from silently auto-renaming files to `(1).zip`.
2. **4-Stage Atomic Sync Pipeline (`SyncViewModel.executeSyncForPair`):**
   - **Stage 1 — Scanning:** Collapses any local `name (1).ext` duplicates, recursively scans local files/subfolders, computes a content-based `FolderSnapshot`, and loads the device's `LocalSyncBaseline`.
   - **Stage 2 — Zipping / Downloading:**
     - *Upload path:* Checks free cache space (`>= max(50% sourceBytes, 4 MB) + 8 MB`), streams files into `cacheDir/sagesavesync_temp_zips/` using `ZipOutputStream` with `Deflater.BEST_SPEED` and 64 KB buffers, preserving nested paths, empty directories, and `entry.time`.
     - *Download path:* Checks free cache space (`>= expectedZipSize + 8 MB`) and streams `GET /api/v1/files/{id}/download` directly to a temp file in app cache with live byte progress.
   - **Stage 3 — Uploading / Merge Extracting:**
     - *Upload path:* Streams the temp `.zip` via `MultipartBody` (`POST /api/v1/files`) directly into `/SageSaveSync` (`folder_id = rootFolderId`) with 30-minute OkHttp read/write timeouts and real-time progress callbacks.
     - *Download path:* Extracts entries into `/storage/emulated/0/<RelativePath>` using `ZipInputStream` + 64 KB buffers. Every entry is canonicalized and verified to stay strictly inside the target root (**Zip-Slip protection**, throwing `SecurityException` on any `../` traversal). Matching files are overwritten (with FUSE delete-before-write + SAF fallback and `setLastModified`), optional `KEEP_BOTH` conflict copies are created before overwrite, and extra local files remain untouched.
   - **Stage 4 — Atomic Manifest Commit & Cleanup:**
     - On upload: Commits `.sagesavesync_manifest.json` with the new `archiveVersion`, `archiveFileJumpId`, `archiveFileName`, `archiveFingerprint`, `archiveZipSizeBytes`, and `archiveUpdatedEpochMs` **before** calling `cleanupOldArchivesForPair(...)` to delete older `_v*.zip` archives for that pair.
     - On download: Re-scans the post-extract local directory and persists the new `LocalSyncBaseline` so preserved extra local files do not cause false re-uploads.
     - A `finally` block guarantees deletion of the temporary `.zip` in cache on success, failure, or cancellation.

### Content Fingerprinting & 3-Way Version Decision Matrix

`ZipArchiveEngine.computeFolderSnapshot()` hashes sorted entries using:
- Directories: `D|<normalizedRelativePath>\n`
- Files: `F|<normalizedRelativePath>|<sizeBytes>|<sha256Hash>\n`

Because raw filesystem modification timestamps are intentionally excluded from the fingerprint, Android FUSE and DOS ZIP 2-second timestamp rounding never cause spurious re-uploads after extraction.

| Local State vs. `LocalSyncBaseline` | Cloud State vs. `LocalSyncBaseline` | `ZipSyncDecision` |
| :--- | :--- | :--- |
| `localFingerprint == cloudFingerprint` | Any valid cloud archive | `SKIP_UP_TO_DATE` (0 MB) |
| Unchanged (`local == baseline.local`) | Unchanged (`cloudVersion == baseline.version`) | `SKIP_UP_TO_DATE` (0 MB) |
| Empty locally | No cloud archive | `EMPTY_BOTH` |
| Empty locally | Cloud archive exists | `DOWNLOAD_AND_EXTRACT` *(unless `UPLOAD_ONLY`)* |
| Files exist locally | No cloud archive | `ZIP_AND_UPLOAD` *(unless `DOWNLOAD_ONLY`)* |
| Unchanged locally | `cloudVersion > baseline.version` | `DOWNLOAD_AND_EXTRACT` (clean fast-forward) |
| Changed locally | Cloud unchanged | `ZIP_AND_UPLOAD` (clean push `vN+1`) |
| Changed locally (or first merge with existing local files) | Cloud also changed / exists | Resolved via `SyncDirection` and `ConflictPolicy` (`KEEP_MOST_RECENT`, `SOURCE_WINS`, `KEEP_BOTH`) |

### FileJump REST API v1 & Manifest Schema

- **Base URL:** `https://filejump.com/api/v1` (`Authorization: Bearer <token>`)
- **Flat Root Folder:** `/SageSaveSync` (cached folder ID in `sagesavesync_filejump_prefs`; zero nested subfolder creation or move calls).
- **Resilient Listing:** Automatically adapts if FileJump rejects `per_page` with HTTP `422` and reconciles `.sagesavesync_manifest.json` against live `.zip` entries in `/SageSaveSync`.
- **Manifest File (`.sagesavesync_manifest.json` inside `/SageSaveSync`):**

```json
{
  "pairs": [
    {
      "id": "pair_windwakerhd_plus",
      "name": "WindWakerHD Plus",
      "localUri": "/storage/emulated/0/WindWakerHD Plus",
      "targetType": "HYBRID",
      "conflictPolicy": "KEEP_MOST_RECENT",
      "syncDirection": "TWO_WAY",
      "autoSync": false,
      "includeSubfolders": true,
      "fileCount": 142,
      "totalBytes": 48234496,
      "lastSyncStatus": "SYNCED (v3)",
      "lastSyncedDeviceName": "Galaxy Tab S9",
      "updatedEpochMs": 1764630000000,
      "archiveFileName": "WindWakerHD_Plus__9f3a1c2d_v3.zip",
      "archiveFileJumpId": "9155812",
      "archiveVersion": 3,
      "archiveFingerprint": "<64-char-sha256>",
      "archiveZipSizeBytes": 21984211,
      "archiveUpdatedEpochMs": 1764629995000
    }
  ],
  "files": [ ... ],
  "devices": [ ... ]
}
```

### Keep-Awake Foreground Service (`SyncKeepAwakeService`)

- **Manifest Declaration:** `android:foregroundServiceType="dataSync"`, `android:exported="false"`, paired with `android:launchMode="singleTop"` on `MainActivity`.
- **Locks Acquired Only While Syncing:**
  - `WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON` in `MainActivity` via `DisposableEffect(transferProgress.isSyncing)`.
  - `PowerManager.PARTIAL_WAKE_LOCK` (plus immediate fallback lock on sync start, 4-hour safety ceiling).
  - `WifiManager.WifiLock` (`WIFI_MODE_FULL_LOW_LATENCY` on API 29+, `WIFI_MODE_FULL_HIGH_PERF` on API 24–28).
- **Notification Channel (`sagesavesync_active_sync`):** Silent `IMPORTANCE_LOW` channel showing live stage title, status message, determinate/indeterminate progress bar (throttled to ~450 ms per stage), tap-to-open intent, and a **Cancel Sync** action (`ACTION_CANCEL_SYNC`) that immediately aborts active OkHttp calls and ZIP streams.
- **Android 15+ Compliance:** Implements `onTimeout(startId, fgsType)` to cancel cleanly and release locks if the OS `dataSync` foreground time budget is ever reached.

### Local Storage, Wi-Fi Direct P2P, & Security

- **Room Database (`syncpulse_local.db`, version 1):**
  - `local_sync_logs`: Rolling audit log (latest 500 entries observed via `Flow`).
  - `local_watched_files`: Local file cache keyed by `(pairId, relativePath)` powering the File Explorer tab.
- **SharedPreferences (Private Mode):**
  - `sagesavesync_filejump_prefs`: FileJump API Bearer Token, cached `/SageSaveSync` root folder ID, manifest file ID, and cached manifest JSON.
  - `sagesavesync_zip_baselines`: Per-pair `LocalSyncBaseline` (`lastSyncedVersion`, `lastSyncedLocalFingerprint`, `lastSyncedCloudFingerprint`, `lastSyncedEpochMs`).
- **Wi-Fi Direct / LAN Socket Engine (`WifiDirectAndFileEngine`):** Uses `WifiP2pManager` for peer discovery/connection and a direct TCP `ServerSocket` on port `8988` for LAN/P2P transfers.
- **Security Practices:** API tokens are user-entered at runtime (never hardcoded in source or APKs); every ZIP extraction entry is validated against Zip-Slip path traversal before any file I/O.

### Android Permissions

| Permission | Scope / Type | Purpose |
| :--- | :--- | :--- |
| `INTERNET`, `ACCESS_NETWORK_STATE` | Install-time | FileJump REST API v1 HTTPS transfers & connectivity checks |
| `WAKE_LOCK` | Install-time | Holds CPU `PARTIAL_WAKE_LOCK` while actively zipping/uploading/downloading |
| `FOREGROUND_SERVICE`, `FOREGROUND_SERVICE_DATA_SYNC` | Install-time | Runs `SyncKeepAwakeService` (`dataSync`) when screen turns off |
| `POST_NOTIFICATIONS` | Runtime (Android 13+) | Displays live transfer progress & Cancel Sync action in status bar/lock screen |
| `MANAGE_EXTERNAL_STORAGE` | Special App Access (Android 11+) | Exact-path read/write mirroring under `/storage/emulated/0/...` |
| `READ_EXTERNAL_STORAGE` (`<=32`), `WRITE_EXTERNAL_STORAGE` (`<=29`) | Runtime (Legacy Android) | Storage access on Android 7–12 |
| `ACCESS_WIFI_STATE`, `CHANGE_WIFI_STATE`, `NEARBY_WIFI_DEVICES` (`neverForLocation`, API 33+), `ACCESS_FINE_LOCATION` / `ACCESS_COARSE_LOCATION` (`<=32`) | Wi-Fi Direct P2P | Optional Wi-Fi Direct peer discovery and `WifiLock` |

### Build, Dependencies, & Automated Tests

- **Stack:** Kotlin `2.4.21`, AGP `9.1.1`, Jetpack Compose BOM `2024.09.00` (Material 3), Room `2.7.0` (KSP `2.3.5`), OkHttp `4.10.0`, Coroutines `1.10.2`, Robolectric `4.16.1`, JUnit `4.13.2`.
- **Build Debug APK:**
  ```bash
  gradle :app:assembleDebug
  ```
- **Run Full Integration Test Suite (JVM / Robolectric — no emulator needed):**
  ```bash
  gradle :app:testDebugUnitTest --tests "com.example.FileJumpSyncIntegrationTest"
  ```

**Automated Test Coverage (`FileJumpSyncIntegrationTest.kt` — 7 Tests):**
1. Multi-subfolder tree (`save`, `save1`, `states`, `user`, `empty_cache`, 250 KB binary) zips and uploads 1 `.zip` directly into `/SageSaveSync` with **0 nested `POST /folders` attempts**, cleans up temp cache ZIP, and skips unchanged resync (`0` uploads).
2. Two-device sync (`Device A ↔ Device B`) with automatic exact-path extraction, preservation of extra local files, zero false re-uploads post-extract, and `v1 → v2 → v3` version progression leaving only the latest `.zip` in `/SageSaveSync`.
3. Offline conflict handling verifying both `KEEP_MOST_RECENT` and `KEEP_BOTH` (local conflict backup copy created before extraction).
4. HTTP 500 upload failure leaves `.sagesavesync_manifest.json` uncorrupted and deletes the temporary cache ZIP.
5. Zip-Slip path traversal (`../../escaped_evil.txt`) strictly rejected with `SecurityException` and zero files written outside target root.
6. Strict FileJump `per_page` HTTP 422 rejection fallback when listing flat `/SageSaveSync` ZIP archives.
7. `SyncKeepAwakeService` lifecycle: starts on sync, stops and releases locks on completion, promotes to foreground, and dispatches the notification's `Cancel Sync` action.
