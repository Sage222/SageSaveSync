# SageSaveSync — Multi-Device Game Save & App Folder Synchronizer

**SageSaveSync** is a multi-device Android file and folder synchronization APK built with a clean **Google Drive Dark Theme** (`#131314` / `#1E1F20`). It keeps game save folders, app data directories, and user folders synchronized at the **exact same storage path** (`/storage/emulated/0/<folder>`) across multiple Android devices using **Firebase Multi-Chunk Binary Cloud Storage** (with standard Google Sign-In—no Google Drive OAuth verification needed) and **Wi-Fi Direct / Local TCP P2P**.

---

## Direct APK Download

Install the pre-compiled Android APK directly onto each of your Android devices:

- **[Download SageSaveSync.apk (Root Direct Link)](./SageSaveSync.apk)**
- **[Download releases/SageSaveSync.apk (Releases Directory)](./releases/SageSaveSync.apk)**

---

## Key Capabilities & Upgrades

1. **First-Boot "Manage All Files" Permission Prompt (`MANAGE_EXTERNAL_STORAGE`):**
   - On first launch on any Android 11+ device, SageSaveSync prompts you to grant **"Allow management of all files"** (`Settings.ACTION_MANAGE_APP_ALL_FILES_ACCESS_PERMISSION`).
   - Granting this permission on both source and target devices ensures that when you set up a folder on Device 1, Device 2 has immediate permission to create that exact folder and download all subfolders and files.
2. **Identical Cross-Device Storage Path (`/storage/emulated/0/<folder>`):**
   - Whether you pick a folder using the Android folder picker (e.g., a folder named `spice`) or choose it from the built-in `/storage/emulated/0` directory browser, SageSaveSync normalizes it to its canonical filesystem path: `/storage/emulated/0/spice`.
   - When Device 2 signs in with the same Google account, it automatically creates `/storage/emulated/0/spice`, recreates all nested subfolders (even empty ones), and downloads every file into `/storage/emulated/0/spice/...`.
3. **Firebase Multi-Chunk Binary Cloud Storage (No Google Drive OAuth Verification Required):**
   - Uses your existing Google Sign-In session directly with Firebase Firestore.
   - Files up to **450 KB** transfer inline in a single document (`cloud_files`), while larger multi-megabyte game saves (> 450 KB, up to 25 MB per file) are automatically split into ordered 450 KB Base64 binary chunks in `/users/{userId}/file_chunks` and reassembled on the target device.
4. **Keep-Most-Recent Conflict Resolution (`KEEP_MOST_RECENT`):**
   - Compares last-modified timestamps (`lastModifiedEpochMs`) and SHA-256 content hashes (`sha256Hash`) across devices so the newest game save or file always wins.
   - Also supports **Keep Both (Timestamped Copy)** and **Source Always Wins**.
5. **Classic Google Drive Dark Theme:**
   - Clean, high-contrast utilitarian dark interface (`#131314` background, `#1E1F20` file cards, `#A8C7FA` Google Blue accents, `#81C995` Google Green sync badges) focused on clear path visibility and on-disk file status.
6. **Wi-Fi Direct & Local TCP `:8988` P2P Transfer + Full Audit Logging:**
   - Transfer folders directly between nearby devices over Wi-Fi Direct / Local LAN TCP sockets without internet bandwidth, and inspect/export every sync event in the **Logs** tab.
