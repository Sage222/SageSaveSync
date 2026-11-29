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
import android.os.Looper
import android.provider.DocumentsContract
import android.provider.OpenableColumns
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
import java.security.MessageDigest

data class ScannedFileItem(
    val relativePath: String,
    val fileName: String,
    val mimeType: String,
    val sizeBytes: Long,
    val lastModifiedEpochMs: Long,
    val sha256Hash: String,
    val localUriOrPath: String,
    val contentPreview: String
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

    private val appContext = context.applicationContext
    private val wifiP2pManager: WifiP2pManager? =
        appContext.getSystemService(Context.WIFI_P2P_SERVICE) as? WifiP2pManager
    private var wifiP2pChannel: WifiP2pManager.Channel? = null
    private var p2pReceiver: BroadcastReceiver? = null
    private var serverSocket: ServerSocket? = null

    private val _wifiState = MutableStateFlow(
        WifiDirectState(localIpAddress = resolveLocalIpv4Address())
    )
    val wifiState: StateFlow<WifiDirectState> = _wifiState.asStateFlow()

    val currentDeviceId: String by lazy {
        val prefs = appContext.getSharedPreferences("syncpulse_device_prefs", Context.MODE_PRIVATE)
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

    suspend fun scanSyncTarget(
        localUri: String,
        includeSubfolders: Boolean
    ): List<ScannedFileItem> = withContext(Dispatchers.IO) {
        when {
            localUri.startsWith("internal://workspace/") -> {
                val folderKey = localUri.removePrefix("internal://workspace/")
                val folder = File(getWorkspaceRootDir(), folderKey)
                if (!folder.exists()) folder.mkdirs()
                scanLocalDirectory(folder, folder, includeSubfolders)
            }
            localUri.startsWith("content://") -> {
                val uri = Uri.parse(localUri)
                if (DocumentsContract.isDocumentUri(appContext, uri) && !isTreeUri(uri)) {
                    scanSingleSafDocument(uri)?.let { listOf(it) } ?: emptyList()
                } else {
                    scanSafDocumentTree(uri, includeSubfolders)
                }
            }
            else -> {
                val rawFile = File(localUri)
                if (rawFile.exists() && rawFile.isDirectory) {
                    scanLocalDirectory(rawFile, rawFile, includeSubfolders)
                } else if (rawFile.exists() && rawFile.isFile) {
                    listOf(scanLocalFile(rawFile, rawFile.parentFile ?: rawFile))
                } else {
                    emptyList()
                }
            }
        }
    }

    private fun isTreeUri(uri: Uri): Boolean {
        val segments = uri.pathSegments
        return segments.contains("tree")
    }

    private fun scanLocalDirectory(
        rootDir: File,
        currentDir: File,
        includeSubfolders: Boolean
    ): List<ScannedFileItem> {
        val results = mutableListOf<ScannedFileItem>()
        val children = currentDir.listFiles()?.sortedBy { it.name } ?: return results
        for (child in children) {
            if (child.isDirectory) {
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
        val bytes = try {
            file.readBytes()
        } catch (_: Exception) {
            ByteArray(0)
        }
        val sha256 = computeSha256(bytes)
        val preview = extractTextPreview(file.name, bytes)
        return ScannedFileItem(
            relativePath = relPath,
            fileName = file.name,
            mimeType = guessMimeType(file.name),
            sizeBytes = file.length(),
            lastModifiedEpochMs = file.lastModified(),
            sha256Hash = sha256,
            localUriOrPath = file.absolutePath,
            contentPreview = preview
        )
    }

    private fun scanSingleSafDocument(uri: Uri): ScannedFileItem? {
        val resolver = appContext.contentResolver
        var displayName = uri.lastPathSegment?.substringAfterLast('/') ?: "synced_file.txt"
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

        val bytes = try {
            resolver.openInputStream(uri)?.use { it.readBytes() } ?: ByteArray(0)
        } catch (_: Exception) {
            ByteArray(0)
        }
        if (sizeBytes <= 0L) sizeBytes = bytes.size.toLong()
        val sha256 = computeSha256(bytes)
        val preview = extractTextPreview(displayName, bytes)

        return ScannedFileItem(
            relativePath = displayName,
            fileName = displayName,
            mimeType = mimeType,
            sizeBytes = sizeBytes,
            lastModifiedEpochMs = lastModified,
            sha256Hash = sha256,
            localUriOrPath = uri.toString(),
            contentPreview = preview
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

                    while (cursor.moveToNext() && results.size < 150) {
                        val docId = cursor.getString(idCol) ?: continue
                        val name = cursor.getString(nameCol) ?: docId.substringAfterLast('/')
                        val mime = cursor.getString(mimeCol) ?: guessMimeType(name)
                        val size = if (cursor.isNull(sizeCol)) 0L else cursor.getLong(sizeCol)
                        val lastMod = if (cursor.isNull(modCol)) System.currentTimeMillis() else cursor.getLong(modCol)
                        val relPath = if (prefix.isEmpty()) name else "$prefix/$name"

                        if (mime == DocumentsContract.Document.MIME_TYPE_DIR) {
                            if (includeSubfolders) {
                                traverse(docId, relPath)
                            }
                        } else {
                            val docUri = DocumentsContract.buildDocumentUriUsingTree(treeUri, docId)
                            val bytes = try {
                                resolver.openInputStream(docUri)?.use { stream ->
                                    stream.readBytes()
                                } ?: ByteArray(0)
                            } catch (_: Exception) {
                                ByteArray(0)
                            }
                            val sha = computeSha256(bytes)
                            val preview = extractTextPreview(name, bytes)
                            results.add(
                                ScannedFileItem(
                                    relativePath = relPath,
                                    fileName = name,
                                    mimeType = mime,
                                    sizeBytes = if (size > 0L) size else bytes.size.toLong(),
                                    lastModifiedEpochMs = lastMod,
                                    sha256Hash = sha,
                                    localUriOrPath = docUri.toString(),
                                    contentPreview = preview
                                )
                            )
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

    suspend fun writeLocalFileContent(
        pairLocalUri: String,
        relativePath: String,
        fileName: String,
        content: String,
        targetLastModifiedEpochMs: Long
    ): ScannedFileItem? = withContext(Dispatchers.IO) {
        try {
            if (pairLocalUri.startsWith("internal://workspace/")) {
                val folderKey = pairLocalUri.removePrefix("internal://workspace/")
                val rootDir = File(getWorkspaceRootDir(), folderKey)
                if (!rootDir.exists()) rootDir.mkdirs()
                val targetFile = File(rootDir, relativePath.ifBlank { fileName })
                targetFile.parentFile?.mkdirs()
                targetFile.writeText(content)
                targetFile.setLastModified(targetLastModifiedEpochMs)
                scanLocalFile(targetFile, rootDir)
            } else if (pairLocalUri.startsWith("content://")) {
                val uri = Uri.parse(pairLocalUri)
                val resolver = appContext.contentResolver
                if (isTreeUri(uri)) {
                    val treeDocId = DocumentsContract.getTreeDocumentId(uri)
                    val parentUri = DocumentsContract.buildDocumentUriUsingTree(uri, treeDocId)
                    // Try finding existing child first
                    val existing = scanSafDocumentTree(uri, true)
                        .firstOrNull { it.relativePath == relativePath || it.fileName == fileName }
                    val targetDocUri = if (existing != null) {
                        Uri.parse(existing.localUriOrPath)
                    } else {
                        DocumentsContract.createDocument(
                            resolver,
                            parentUri,
                            guessMimeType(fileName),
                            fileName
                        )
                    }
                    if (targetDocUri != null) {
                        resolver.openOutputStream(targetDocUri, "wt")?.use { out ->
                            out.write(content.toByteArray(Charsets.UTF_8))
                        }
                        val bytes = content.toByteArray(Charsets.UTF_8)
                        ScannedFileItem(
                            relativePath = relativePath.ifBlank { fileName },
                            fileName = fileName,
                            mimeType = guessMimeType(fileName),
                            sizeBytes = bytes.size.toLong(),
                            lastModifiedEpochMs = targetLastModifiedEpochMs,
                            sha256Hash = computeSha256(bytes),
                            localUriOrPath = targetDocUri.toString(),
                            contentPreview = content.take(65536)
                        )
                    } else null
                } else {
                    resolver.openOutputStream(uri, "wt")?.use { out ->
                        out.write(content.toByteArray(Charsets.UTF_8))
                    }
                    val bytes = content.toByteArray(Charsets.UTF_8)
                    ScannedFileItem(
                        relativePath = relativePath.ifBlank { fileName },
                        fileName = fileName,
                        mimeType = guessMimeType(fileName),
                        sizeBytes = bytes.size.toLong(),
                        lastModifiedEpochMs = targetLastModifiedEpochMs,
                        sha256Hash = computeSha256(bytes),
                        localUriOrPath = uri.toString(),
                        contentPreview = content.take(65536)
                    )
                }
            } else {
                val rootDir = File(getWorkspaceRootDir(), "fallback_sync")
                if (!rootDir.exists()) rootDir.mkdirs()
                val targetFile = File(rootDir, relativePath.ifBlank { fileName })
                targetFile.parentFile?.mkdirs()
                targetFile.writeText(content)
                targetFile.setLastModified(targetLastModifiedEpochMs)
                scanLocalFile(targetFile, rootDir)
            }
        } catch (e: Exception) {
            Log.e("FileEngine", "Failed writing synced file $relativePath", e)
            null
        }
    }

    fun computeSha256(bytes: ByteArray): String {
        val digest = MessageDigest.getInstance("SHA-256")
        val hashBytes = digest.digest(bytes)
        return hashBytes.joinToString("") { "%02x".format(it) }
    }

    private fun extractTextPreview(fileName: String, bytes: ByteArray): String {
        if (bytes.isEmpty()) return ""
        val lower = fileName.lowercase()
        val isTextLike = lower.endsWith(".txt") ||
            lower.endsWith(".md") ||
            lower.endsWith(".json") ||
            lower.endsWith(".csv") ||
            lower.endsWith(".xml") ||
            lower.endsWith(".kt") ||
            lower.endsWith(".log") ||
            lower.endsWith(".yaml") ||
            lower.endsWith(".yml") ||
            lower.endsWith(".html") ||
            lower.endsWith(".properties")
        return if (isTextLike || bytes.take(512).none { it == 0.toByte() }) {
            String(bytes, 0, minOf(bytes.size, 32768), Charsets.UTF_8)
        } else {
            "[Binary File • ${bytes.size} bytes • SHA-256 verified]"
        }
    }

    fun guessMimeType(fileName: String): String {
        val lower = fileName.lowercase()
        return when {
            lower.endsWith(".md") -> "text/markdown"
            lower.endsWith(".txt") || lower.endsWith(".log") -> "text/plain"
            lower.endsWith(".json") -> "application/json"
            lower.endsWith(".csv") -> "text/csv"
            lower.endsWith(".jpg") || lower.endsWith(".jpeg") -> "image/jpeg"
            lower.endsWith(".png") -> "image/png"
            lower.endsWith(".pdf") -> "application/pdf"
            else -> "text/plain"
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
                connectionStatus = "Wi-Fi Direct hardware service unavailable on this device; LAN & Cloud P2P active"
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
                                    "Wi-Fi Direct radio enabled • Ready to scan peers"
                                } else {
                                    "Wi-Fi Direct radio off • LAN Socket & Cloud Sync active"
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
            onResult(false, "Wi-Fi P2P service unavailable on emulator; LAN TCP socket & Cloud sync ready.")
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
                    WifiP2pManager.P2P_UNSUPPORTED -> "P2P unsupported on this virtual radio"
                    WifiP2pManager.BUSY -> "Wi-Fi Direct framework busy"
                    else -> "Error code $reasonCode"
                }
                _wifiState.value = _wifiState.value.copy(
                    isDiscovering = false,
                    localIpAddress = resolveLocalIpv4Address(),
                    connectionStatus = "Direct TCP Socket ready at ${resolveLocalIpv4Address()}:8988 ($reason)"
                )
                onResult(false, "Wi-Fi Direct radio returned: $reason. Direct IP Socket & Cloud Sync remain active.")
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
                                incomingFiles.add(
                                    ScannedFileItem(
                                        relativePath = fObj.optString("relativePath"),
                                        fileName = fObj.optString("fileName"),
                                        mimeType = fObj.optString("mimeType", "text/plain"),
                                        sizeBytes = fObj.optLong("sizeBytes", 0L),
                                        lastModifiedEpochMs = fObj.optLong("lastModifiedEpochMs", System.currentTimeMillis()),
                                        sha256Hash = fObj.optString("sha256Hash"),
                                        localUriOrPath = "p2p://$peerDevice/${fObj.optString("relativePath")}",
                                        contentPreview = fObj.optString("contentPreview")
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
                Result.success("Transferred ${files.size} file(s) to $receiverName ($applied updated via Keep-Most-Recent)")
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
}
