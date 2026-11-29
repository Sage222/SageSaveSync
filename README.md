# SageSaveSync — Multi-Device Game Save & App Folder Synchronizer

**SageSaveSync** is a multi-device Android file and folder synchronization APK built with a clean **Google Drive Dark Theme** (`#131314` / `#1E1F20`). It keeps game save folders, app data directories, and user folders synchronized at the **exact same storage path** (`/storage/emulated/0/<folder>`) across multiple Android devices while storing all files in a dedicated **`SageSaveSync`** folder on your **FileJump Cloud Storage** (`/SageSaveSync/<FolderName>/<relativePath>`), coordinated by **Firebase Real-Time Sync** and **Wi-Fi Direct / Local TCP P2P**.

---

## Direct APK Download

Install the pre-compiled Android APK directly onto each of your Android devices:

- **[Download SageSaveSync.apk (Root Direct Link)](./SageSaveSync.apk)**
- **[Download releases/SageSaveSync.apk (Releases Directory)](./releases/SageSaveSync.apk)**

---

## Setting Up Your FileJump API Key (In-App Settings Menu)

Your FileJump API token is **never compiled into the APK**. Instead, enter it directly inside the app:

1. Generate an API Access Token from your FileJump web dashboard (**Account Settings → API Access Tokens**).
2. Open **SageSaveSync** and tap the **Settings (Gear)** icon in the top bar (or tap **Set API Key / Settings** on the FileJump status card).
3. Paste your FileJump API Token and leave **"Sync API Key to my other signed-in devices"** enabled so your second Android device receives the token automatically.
4. Tap **Save & Verify `/SageSaveSync`**. SageSaveSync connects to `https://filejump.com/api/v1/`, verifies or creates the root **`SageSaveSync`** folder on your FileJump drive, and uses direct high-speed HTTP binary uploads/downloads for all synced folders.

---

## Key Capabilities

1. **FileJump Primary Cloud Storage (`/SageSaveSync`) + Real-Time Device Sync:**
   - Every synced folder pair (for example, `spice` at `/storage/emulated/0/spice`) is stored inside **`/SageSaveSync/spice/...`** on your FileJump account (`POST /api/v1/folders`, `POST /api/v1/files`, `GET /api/v1/files/{id}/download`).
   - Files remain accessible on your FileJump cloud drive while Firebase Firestore coordinates instant real-time change notifications across your signed-in Android devices.
   - If no FileJump API token is configured yet, SageSaveSync automatically falls back to Firebase Multi-Chunk Binary Storage.
2. **First-Boot "Manage All Files" Permission Prompt (`MANAGE_EXTERNAL_STORAGE`):**
   - On first launch on any Android 11+ device, SageSaveSync prompts you to grant **"Allow management of all files"** (`Settings.ACTION_MANAGE_APP_ALL_FILES_ACCESS_PERMISSION`) so target devices can automatically create folders, subfolders, and download synced files.
3. **Identical Cross-Device Storage Path (`/storage/emulated/0/<folder>`):**
   - Whether you pick a folder using the Android folder picker or the built-in `/storage/emulated/0` directory browser, SageSaveSync normalizes it to `/storage/emulated/0/<folder>` and keeps the exact same path synchronized on all devices.
4. **Keep-Most-Recent Conflict Resolution (`KEEP_MOST_RECENT`):**
   - Compares last-modified timestamps (`lastModifiedEpochMs`) and SHA-256 content hashes (`sha256Hash`) across devices so the newest game save or file always wins.
5. **Wi-Fi Direct & Local TCP `:8988` P2P Transfer + Full Audit Logging:**
   - Transfer folders directly between nearby devices over Wi-Fi Direct / Local LAN TCP sockets and inspect/export every sync event in the **Activity Log** tab.
