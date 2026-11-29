# SyncPulse — Multi-Device Android File & Folder Synchronization

[![Download SyncPulse APK](https://img.shields.io/badge/Download_APK-SyncPulse_v1.0-06B6D4?style=for-the-badge&logo=android&logoColor=white)](./SyncPulse.apk)

**SyncPulse** is a multi-device Android application built with Kotlin and Jetpack Compose that keeps your selected files and folders synchronized across phones, tablets, and foldables via **Wi-Fi Direct (Peer-to-Peer TCP Sockets)** and **Cloud Integration**, featuring automatic **Keep Most Recent File** conflict resolution and full searchable audit logging.

---

## Direct APK Download

Install **SyncPulse** directly on your Android devices (Android 7.0 / API 24+):

- **Root APK Download:** [`./SyncPulse.apk`](./SyncPulse.apk)
- **Releases Folder APK Download:** [`./releases/SyncPulse.apk`](./releases/SyncPulse.apk)

---

## Core Features

1. **Choose Any Files or Folders (`Storage Access Framework` & Managed Workspaces)**
   - Select any folder (`OpenDocumentTree`) or individual file (`OpenDocument`) on your device with persistent read/write URI permissions, or use the pre-seeded workspace folders (`Project Docs Vault` and `Field Telemetry Folder`).
   - Supports recursive subfolder traversal and automatic background sync toggles per folder pair.

2. **"Keep Most Recent File" Conflict Resolution Engine**
   - Compares every file across devices using both **millisecond modification timestamps (`lastModifiedEpochMs`)** and **SHA-256 content hashes**.
   - Configurable conflict policies per sync pair:
     - **Keep Most Recent File (Default):** Automatically retains and propagates the newest file modification across devices.
     - **This Device Always Wins (`SOURCE_WINS`):** Local modifications overwrite remote versions when hashes differ.
     - **Keep Both (`KEEP_BOTH`):** Preserves both versions by branching the remote conflict copy with the peer device name appended.

3. **Dual Transport: Wi-Fi Direct P2P + Cloud Sync**
   - **Wi-Fi Direct & Local TCP P2P (`:8988`):** Discover nearby Android peers via `WifiP2pManager`, host a local P2P TCP sync socket server on port `8988`, and push folder pairs directly between device IPs without requiring external internet bandwidth.
   - **Cloud Fleet Sync (Firebase Firestore + Google Sign-In):** Real-time multi-device file index, payload synchronization, and device fleet heartbeat across all devices signed in with your account.

4. **Interactive File Explorer & Conflict Resolution Lab**
   - Inspect every synchronized file's modification timestamp, SHA-256 checksum prefix, byte size, revision number, and winning device.
   - Edit or create files directly inside the app and test **Keep Most Recent File** behavior against simulated newer (`+45s`) or older (`-120s`) peer device timestamps.

5. **Full Searchable & Exportable Audit Logging**
   - Tracks both on-device **Room SQLite** logs and multi-device **Cloud Firestore** audit logs.
   - Filter by severity (`ALL`, `CONFLICT`, `SUCCESS`, `INFO`, `WARN`, `ERROR`), filter by transport (`CLOUD`, `WIFI_DIRECT`, `LOCAL_ENGINE`), search by filename/hash/device, and export full diagnostic `.txt` log reports via the Android file saver or share sheet.

---

## Installing on Multiple Devices

1. Download [`./SyncPulse.apk`](./SyncPulse.apk) onto each Android device.
2. Open the APK to install (allow installation from your browser or file manager if prompted).
3. Launch **SyncPulse** and sign in with Google to link your multi-device fleet, or open the **Wi-Fi Direct** tab to host/connect over local peer-to-peer sockets on port `8988`.
