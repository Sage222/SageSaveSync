# SageSaveSync — Multi-Device Game Save & App Folder Synchronizer

**SageSaveSync** is a multi-device Android file and folder synchronization APK built with a clean **Google Drive Dark Theme** (`#131314` / `#1E1F20`). It treats your **`SageSaveSync`** root folder on **FileJump Cloud Storage** as a **1:1 mirror of Android Internal Storage (`/storage/emulated/0/`)** across all your Android devices:

| FileJump Cloud Path | Device 1 & Device 2 Internal Storage Path |
| :--- | :--- |
| `SageSaveSync/DOS Games/...` | `/storage/emulated/0/DOS Games/...` |
| `SageSaveSync/spice/...` | `/storage/emulated/0/spice/...` |
| `SageSaveSync/Android/data/com.something.something/...` | `/storage/emulated/0/Android/data/com.something.something/...` |

---

## Direct APK Download

Install the pre-compiled Android APK directly onto each of your Android devices:

- **[Download SageSaveSync.apk (Root Direct Link)](./SageSaveSync.apk)**
- **[Download releases/SageSaveSync.apk (Releases Directory)](./releases/SageSaveSync.apk)**

---

## How to Sync Across Device 1 and Device 2

1. **Grant "Manage All Files" on Both Devices:**
   - On first launch on each device, tap **Grant All Files Access** so SageSaveSync has permission to create folders and download files in `/storage/emulated/0/...`.
2. **Enter Your FileJump API Token in Settings (Never Compiled into the APK):**
   - Open **SageSaveSync** and tap the **Settings (Gear)** icon in the top bar (or tap **Set API Key** on the FileJump status card).
   - Paste your FileJump API Bearer Token (from **FileJump → Account Settings → API**) and tap **Save & Connect FileJump**.
3. **On Device 1 (Adding Folders to Sync):**
   - Tap **Add Folder** and choose any folder (e.g. `DOS Games`, `spice`, or `Android/data/com.something.something`).
   - SageSaveSync uploads the folder and all its files/subfolders to `SageSaveSync/<RelativePath>` on FileJump.
4. **On Device 2 (Zero Manual Folder Setup Needed):**
   - Simply enter the same FileJump API Token in **Settings** and tap **Save & Connect FileJump** (or tap **Sync All Folders**).
   - SageSaveSync automatically crawls your `SageSaveSync/` folder on FileJump, discovers every synced folder (`DOS Games`, `Android/data/com.something.something`, etc.), creates the exact matching `/storage/emulated/0/<RelativePath>` folders on Device 2, and downloads all files and subfolders.
