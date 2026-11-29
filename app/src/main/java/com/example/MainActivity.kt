package com.example

import android.os.Bundle
import androidx.activity.ComponentActivity
import androidx.activity.compose.BackHandler
import androidx.activity.compose.setContent
import androidx.activity.enableEdgeToEdge
import androidx.compose.animation.AnimatedVisibility
import androidx.compose.foundation.background
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.BoxWithConstraints
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.WindowInsets
import androidx.compose.foundation.layout.fillMaxHeight
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.safeDrawing
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.automirrored.filled.Logout
import androidx.compose.material.icons.filled.Close
import androidx.compose.material.icons.filled.FolderCopy
import androidx.compose.material.icons.filled.FolderOpen
import androidx.compose.material.icons.filled.ReceiptLong
import androidx.compose.material.icons.filled.Security
import androidx.compose.material.icons.filled.Settings
import androidx.compose.material.icons.filled.Sync
import androidx.compose.material.icons.filled.WifiTethering
import androidx.compose.material.icons.outlined.FolderCopy
import androidx.compose.material.icons.outlined.FolderOpen
import androidx.compose.material.icons.outlined.ReceiptLong
import androidx.compose.material.icons.outlined.WifiTethering
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.Button
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.NavigationBar
import androidx.compose.material3.NavigationBarItem
import androidx.compose.material3.NavigationRail
import androidx.compose.material3.NavigationRailItem
import androidx.compose.material3.Scaffold
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.material3.TopAppBar
import androidx.compose.material3.TopAppBarDefaults
import androidx.compose.runtime.Composable
import androidx.compose.runtime.DisposableEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.key
import androidx.compose.runtime.mutableIntStateOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberCoroutineScope
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.graphics.vector.ImageVector
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.res.stringResource
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import androidx.credentials.CredentialManager
import androidx.lifecycle.Lifecycle
import androidx.lifecycle.LifecycleEventObserver
import androidx.lifecycle.ViewModelProvider.AndroidViewModelFactory.Companion.APPLICATION_KEY
import androidx.lifecycle.compose.LocalLifecycleOwner
import androidx.lifecycle.compose.collectAsStateWithLifecycle
import androidx.lifecycle.viewmodel.compose.viewModel
import androidx.lifecycle.viewmodel.initializer
import androidx.lifecycle.viewmodel.viewModelFactory
import com.example.data.FileJumpClient
import com.example.data.LocalSyncDatabase
import com.example.data.SyncCloudRepository
import com.example.data.WifiDirectAndFileEngine
import com.example.ui.AuthScreen
import com.example.ui.FileExplorerAndConflictLabTab
import com.example.ui.FullAuditLogsTab
import com.example.ui.SageSaveSyncSettingsDialog
import com.example.ui.SyncPairsDashboardTab
import com.example.ui.SyncViewModel
import com.example.ui.WifiDirectAndPeersTab
import com.example.ui.launchManageAllFilesSettings
import com.example.ui.signOut
import com.example.ui.theme.MyApplicationTheme
import com.google.firebase.Firebase
import com.google.firebase.auth.FirebaseAuth
import com.google.firebase.auth.auth
import com.google.firebase.firestore.FirebaseFirestore

class MainActivity : ComponentActivity() {
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        enableEdgeToEdge()
        setContent {
            MyApplicationTheme(darkTheme = true) {
                AppContent()
            }
        }
    }
}

@Composable
fun AppContent() {
    val context = LocalContext.current
    val lifecycleOwner = LocalLifecycleOwner.current
    val tempFileEngine = remember(context) { WifiDirectAndFileEngine(context.applicationContext) }

    var hasAllFilesAccess by remember {
        mutableStateOf(tempFileEngine.hasAllFilesAccessPermission())
    }
    var dismissedFirstBootPermissionPrompt by rememberSaveable {
        mutableStateOf(false)
    }

    DisposableEffect(lifecycleOwner) {
        val observer = LifecycleEventObserver { _, event ->
            if (event == Lifecycle.Event.ON_RESUME) {
                hasAllFilesAccess = tempFileEngine.hasAllFilesAccessPermission()
            }
        }
        lifecycleOwner.lifecycle.addObserver(observer)
        onDispose {
            lifecycleOwner.lifecycle.removeObserver(observer)
        }
    }

    // First-boot "Manage All Files" permission modal so every device grants storage access right away
    if (!hasAllFilesAccess && !dismissedFirstBootPermissionPrompt) {
        AlertDialog(
            onDismissRequest = { dismissedFirstBootPermissionPrompt = true },
            icon = {
                Icon(
                    imageVector = Icons.Default.Security,
                    contentDescription = "Manage All Files Permission",
                    tint = MaterialTheme.colorScheme.primary
                )
            },
            title = {
                Text(
                    text = "Allow \"Manage All Files\" Access",
                    style = MaterialTheme.typography.titleLarge,
                    fontWeight = FontWeight.SemiBold
                )
            },
            text = {
                Column(verticalArrangement = Arrangement.spacedBy(8.dp)) {
                    Text(
                        text = "SageSaveSync keeps game saves and app folders synchronized at the exact same storage path across all your Android devices (for example, /storage/emulated/0/spice).",
                        style = MaterialTheme.typography.bodyMedium
                    )
                    Text(
                        text = "Please grant \"Allow management of all files\" so SageSaveSync can automatically create folders, subfolders, and download synced files on this device.",
                        style = MaterialTheme.typography.bodySmall,
                        color = MaterialTheme.colorScheme.onSurfaceVariant
                    )
                }
            },
            confirmButton = {
                Button(
                    onClick = {
                        launchManageAllFilesSettings(context)
                    },
                    modifier = Modifier.testTag("first_boot_grant_all_files_button")
                ) {
                    Text("Grant All Files Access")
                }
            },
            dismissButton = {
                TextButton(
                    onClick = { dismissedFirstBootPermissionPrompt = true },
                    modifier = Modifier.testTag("first_boot_later_button")
                ) {
                    Text("Remind Me Later")
                }
            }
        )
    }

    var currentUser by remember { mutableStateOf(Firebase.auth.currentUser) }

    DisposableEffect(Unit) {
        val listener = FirebaseAuth.AuthStateListener { auth ->
            currentUser = auth.currentUser
        }
        Firebase.auth.addAuthStateListener(listener)
        onDispose {
            Firebase.auth.removeAuthStateListener(listener)
        }
    }

    val user = currentUser
    if (user == null) {
        AuthScreen(
            onAuthSuccess = {
                currentUser = Firebase.auth.currentUser
            }
        )
    } else {
        val uid = user.uid
        key(uid) {
            SageSaveSyncAuthenticatedShell(
                currentUserId = uid,
                userEmail = user.email ?: user.displayName ?: "Authenticated Account"
            )
        }
    }
}

private data class NavTabItem(
    val index: Int,
    val labelRes: Int,
    val selectedIcon: ImageVector,
    val unselectedIcon: ImageVector,
    val testTag: String
)

@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun SageSaveSyncAuthenticatedShell(
    currentUserId: String,
    userEmail: String
) {
    val context = LocalContext.current
    val lifecycleOwner = LocalLifecycleOwner.current
    val scope = rememberCoroutineScope()
    val credentialManager = remember(context) { CredentialManager.create(context) }

    // Instantiate ViewModel keyed by currentUserId and configured with R.string.firestore_database_id
    val viewModel: SyncViewModel = viewModel(
        key = currentUserId,
        factory = viewModelFactory {
            initializer {
                val app = checkNotNull(this[APPLICATION_KEY]) {
                    "APPLICATION_KEY missing from CreationExtras"
                }
                val databaseId = app.getString(R.string.firestore_database_id)
                val firestore = FirebaseFirestore.getInstance(databaseId)
                val cloudRepo = SyncCloudRepository(firestore)
                val localDb = LocalSyncDatabase.getInstance(app)
                val fileEngine = WifiDirectAndFileEngine(app)
                val fileJumpClient = FileJumpClient(app)
                SyncViewModel(
                    cloudRepository = cloudRepo,
                    localDao = localDb.localSyncDao(),
                    fileEngine = fileEngine,
                    fileJumpClient = fileJumpClient,
                    currentUserId = currentUserId
                )
            }
        }
    )

    // Refresh MANAGE_EXTERNAL_STORAGE permission status when returning to app
    DisposableEffect(lifecycleOwner, viewModel) {
        val observer = LifecycleEventObserver { _, event ->
            if (event == Lifecycle.Event.ON_RESUME) {
                viewModel.refreshPermissionState()
            }
        }
        lifecycleOwner.lifecycle.addObserver(observer)
        onDispose {
            lifecycleOwner.lifecycle.removeObserver(observer)
        }
    }

    val syncPairsState by viewModel.syncPairsState.collectAsStateWithLifecycle()
    val cloudFilesState by viewModel.cloudFilesState.collectAsStateWithLifecycle()
    val cloudLogsState by viewModel.cloudLogsState.collectAsStateWithLifecycle()
    val devicesState by viewModel.devicesState.collectAsStateWithLifecycle()
    val localLogs by viewModel.localLogsState.collectAsStateWithLifecycle()
    val localWatchedFiles by viewModel.localWatchedFilesState.collectAsStateWithLifecycle()
    val wifiState by viewModel.wifiState.collectAsStateWithLifecycle()
    val transferProgress by viewModel.transferProgress.collectAsStateWithLifecycle()
    val bannerNotice by viewModel.bannerNotice.collectAsStateWithLifecycle()
    val hasAllFilesAccess by viewModel.hasAllFilesAccess.collectAsStateWithLifecycle()
    val fileJumpStatus by viewModel.fileJumpStatus.collectAsStateWithLifecycle()
    val selectedLogLevelFilter by viewModel.selectedLogLevelFilter.collectAsStateWithLifecycle()
    val selectedTransportFilter by viewModel.selectedTransportFilter.collectAsStateWithLifecycle()
    val logSearchQuery by viewModel.logSearchQuery.collectAsStateWithLifecycle()

    var selectedTabIndex by rememberSaveable { mutableIntStateOf(0) }
    var selectedExplorerPairId by rememberSaveable { mutableStateOf<String?>(null) }
    var showSettingsDialog by rememberSaveable { mutableStateOf(false) }

    if (showSettingsDialog) {
        SageSaveSyncSettingsDialog(
            fileJumpStatus = fileJumpStatus,
            initialApiToken = viewModel.fileJumpClient.getApiToken(),
            hasAllFilesAccess = hasAllFilesAccess,
            onSaveFileJumpSettings = { apiToken, syncAcrossDevices ->
                viewModel.saveAndTestFileJumpSettings(
                    apiToken = apiToken,
                    syncAcrossDevices = syncAcrossDevices
                )
            },
            onRequestAllFilesAccess = {
                launchManageAllFilesSettings(context)
            },
            onDismiss = { showSettingsDialog = false }
        )
    }

    // Mandatory BackHandler on non-home tabs per navigation guidelines
    BackHandler(enabled = selectedTabIndex != 0) {
        selectedTabIndex = 0
    }

    val tabs = listOf(
        NavTabItem(
            index = 0,
            labelRes = R.string.tab_dashboard,
            selectedIcon = Icons.Filled.FolderCopy,
            unselectedIcon = Icons.Outlined.FolderCopy,
            testTag = "nav_tab_pairs"
        ),
        NavTabItem(
            index = 1,
            labelRes = R.string.tab_files,
            selectedIcon = Icons.Filled.FolderOpen,
            unselectedIcon = Icons.Outlined.FolderOpen,
            testTag = "nav_tab_files"
        ),
        NavTabItem(
            index = 2,
            labelRes = R.string.tab_wifi_direct,
            selectedIcon = Icons.Filled.WifiTethering,
            unselectedIcon = Icons.Outlined.WifiTethering,
            testTag = "nav_tab_wifi_direct"
        ),
        NavTabItem(
            index = 3,
            labelRes = R.string.tab_logs,
            selectedIcon = Icons.Filled.ReceiptLong,
            unselectedIcon = Icons.Outlined.ReceiptLong,
            testTag = "nav_tab_logs"
        )
    )

    BoxWithConstraints(modifier = Modifier.fillMaxSize()) {
        val isExpandedScreen = maxWidth >= 720.dp

        Scaffold(
            contentWindowInsets = WindowInsets.safeDrawing,
            topBar = {
                TopAppBar(
                    title = {
                        Row(
                            verticalAlignment = Alignment.CenterVertically,
                            horizontalArrangement = Arrangement.spacedBy(10.dp)
                        ) {
                            Box(
                                modifier = Modifier
                                    .size(34.dp)
                                    .clip(CircleShape)
                                    .background(MaterialTheme.colorScheme.primaryContainer),
                                contentAlignment = Alignment.Center
                            ) {
                                Icon(
                                    imageVector = Icons.Default.Sync,
                                    contentDescription = null,
                                    tint = MaterialTheme.colorScheme.onPrimaryContainer,
                                    modifier = Modifier.size(18.dp)
                                )
                            }
                            Column {
                                Text(
                                    text = stringResource(R.string.app_name),
                                    style = MaterialTheme.typography.titleLarge
                                )
                                Text(
                                    text = "${viewModel.currentDeviceName} • $userEmail",
                                    style = MaterialTheme.typography.labelSmall,
                                    color = MaterialTheme.colorScheme.onSurfaceVariant,
                                    maxLines = 1,
                                    overflow = TextOverflow.Ellipsis
                                )
                            }
                        }
                    },
                    actions = {
                        if (!hasAllFilesAccess) {
                            IconButton(
                                onClick = { launchManageAllFilesSettings(context) },
                                modifier = Modifier.testTag("topbar_permissions_button")
                            ) {
                                Icon(
                                    imageVector = Icons.Default.Security,
                                    contentDescription = "Grant Manage All Files Permission",
                                    tint = MaterialTheme.colorScheme.error
                                )
                            }
                        }
                        IconButton(
                            onClick = { viewModel.syncAllPairsNow() },
                            modifier = Modifier.testTag("topbar_sync_all_button")
                        ) {
                            Icon(
                                imageVector = Icons.Default.Sync,
                                contentDescription = "Sync All Now",
                                tint = MaterialTheme.colorScheme.primary
                            )
                        }
                        IconButton(
                            onClick = { showSettingsDialog = true },
                            modifier = Modifier.testTag("topbar_settings_button")
                        ) {
                            Icon(
                                imageVector = Icons.Default.Settings,
                                contentDescription = "Settings & FileJump API Key",
                                tint = if (fileJumpStatus.hasToken) {
                                    MaterialTheme.colorScheme.primary
                                } else {
                                    MaterialTheme.colorScheme.onSurfaceVariant
                                }
                            )
                        }
                        IconButton(
                            onClick = {
                                signOut(
                                    credentialManager = credentialManager,
                                    scope = scope
                                )
                            },
                            modifier = Modifier.testTag("topbar_sign_out_button")
                        ) {
                            Icon(
                                imageVector = Icons.AutoMirrored.Filled.Logout,
                                contentDescription = "Sign Out",
                                tint = MaterialTheme.colorScheme.onSurfaceVariant
                            )
                        }
                    },
                    colors = TopAppBarDefaults.topAppBarColors(
                        containerColor = MaterialTheme.colorScheme.background
                    )
                )
            },
            bottomBar = {
                if (!isExpandedScreen) {
                    NavigationBar(
                        containerColor = MaterialTheme.colorScheme.surface
                    ) {
                        tabs.forEach { tab ->
                            val selected = selectedTabIndex == tab.index
                            NavigationBarItem(
                                selected = selected,
                                onClick = { selectedTabIndex = tab.index },
                                icon = {
                                    Icon(
                                        imageVector = if (selected) tab.selectedIcon else tab.unselectedIcon,
                                        contentDescription = stringResource(tab.labelRes)
                                    )
                                },
                                label = {
                                    Text(
                                        text = stringResource(tab.labelRes),
                                        maxLines = 1,
                                        overflow = TextOverflow.Ellipsis
                                    )
                                },
                                modifier = Modifier.testTag(tab.testTag)
                            )
                        }
                    }
                }
            }
        ) { innerPadding ->
            Row(
                modifier = Modifier
                    .fillMaxSize()
                    .padding(innerPadding)
            ) {
                if (isExpandedScreen) {
                    NavigationRail(
                        containerColor = MaterialTheme.colorScheme.surface,
                        modifier = Modifier.fillMaxHeight()
                    ) {
                        tabs.forEach { tab ->
                            val selected = selectedTabIndex == tab.index
                            NavigationRailItem(
                                selected = selected,
                                onClick = { selectedTabIndex = tab.index },
                                icon = {
                                    Icon(
                                        imageVector = if (selected) tab.selectedIcon else tab.unselectedIcon,
                                        contentDescription = stringResource(tab.labelRes)
                                    )
                                },
                                label = { Text(stringResource(tab.labelRes)) },
                                modifier = Modifier.testTag(tab.testTag)
                            )
                        }
                    }
                }

                Column(modifier = Modifier.fillMaxSize()) {
                    // Dismissible Status Notification Banner
                    AnimatedVisibility(visible = bannerNotice != null) {
                        Surface(
                            color = MaterialTheme.colorScheme.primaryContainer,
                            shape = RoundedCornerShape(8.dp),
                            modifier = Modifier
                                .fillMaxWidth()
                                .padding(horizontal = 16.dp, vertical = 6.dp)
                        ) {
                            Row(
                                modifier = Modifier.padding(horizontal = 14.dp, vertical = 10.dp),
                                verticalAlignment = Alignment.CenterVertically,
                                horizontalArrangement = Arrangement.SpaceBetween
                            ) {
                                Text(
                                    text = bannerNotice ?: "",
                                    style = MaterialTheme.typography.bodySmall,
                                    color = MaterialTheme.colorScheme.onPrimaryContainer,
                                    modifier = Modifier.weight(1f)
                                )
                                Spacer(modifier = Modifier.width(8.dp))
                                IconButton(
                                    onClick = { viewModel.dismissBannerNotice() },
                                    modifier = Modifier.size(24.dp)
                                ) {
                                    Icon(
                                        imageVector = Icons.Default.Close,
                                        contentDescription = "Dismiss notification",
                                        tint = MaterialTheme.colorScheme.onPrimaryContainer,
                                        modifier = Modifier.size(16.dp)
                                    )
                                }
                            }
                        }
                    }

                    Box(modifier = Modifier.fillMaxSize()) {
                        when (selectedTabIndex) {
                            0 -> SyncPairsDashboardTab(
                                syncPairsState = syncPairsState,
                                devicesState = devicesState,
                                transferProgress = transferProgress,
                                hasAllFilesAccess = hasAllFilesAccess,
                                fileJumpStatus = fileJumpStatus,
                                currentDeviceName = viewModel.currentDeviceName,
                                fileEngine = viewModel.fileEngine,
                                onRequestAllFilesAccess = {
                                    launchManageAllFilesSettings(context)
                                },
                                onOpenSettings = {
                                    showSettingsDialog = true
                                },
                                onSyncAllNow = { viewModel.syncAllPairsNow() },
                                onSyncSinglePair = { pair -> viewModel.syncSinglePairNow(pair) },
                                onCreateSyncPair = { name, uri, targetType, policy, direction, auto, sub ->
                                    viewModel.createNewSyncPair(
                                        name = name,
                                        localUriOrPath = uri,
                                        targetType = targetType,
                                        conflictPolicy = policy,
                                        syncDirection = direction,
                                        autoSync = auto,
                                        includeSubfolders = sub
                                    )
                                },
                                onUpdateConflictPolicy = { pair, policy ->
                                    viewModel.updatePairConflictPolicy(pair, policy)
                                },
                                onToggleAutoSync = { pair -> viewModel.togglePairAutoSync(pair) },
                                onDeletePair = { pair -> viewModel.deleteSyncPair(pair) },
                                onOpenPairInExplorer = { pair ->
                                    selectedExplorerPairId = pair.id
                                    selectedTabIndex = 1
                                }
                            )

                            1 -> FileExplorerAndConflictLabTab(
                                syncPairsState = syncPairsState,
                                cloudFilesState = cloudFilesState,
                                localWatchedFiles = localWatchedFiles,
                                selectedPairId = selectedExplorerPairId,
                                fileEngine = viewModel.fileEngine,
                                onSelectPairId = { id -> selectedExplorerPairId = id },
                                onSaveOrSimulateFileRevision = { pair, relPath, fName, content, origin ->
                                    viewModel.saveOrSimulateFileRevision(
                                        pair = pair,
                                        relativePath = relPath,
                                        fileName = fName,
                                        newContent = content,
                                        simulateOrigin = origin
                                    )
                                },
                                onSyncPairNow = { pair -> viewModel.syncSinglePairNow(pair) }
                            )

                            2 -> WifiDirectAndPeersTab(
                                wifiState = wifiState,
                                devicesState = devicesState,
                                syncPairsState = syncPairsState,
                                currentDeviceId = viewModel.currentDeviceId,
                                currentDeviceName = viewModel.currentDeviceName,
                                onScanWifiDirectPeers = { viewModel.scanWifiDirectPeers() },
                                onConnectWifiDirectPeer = { peer -> viewModel.connectWifiDirectPeer(peer) },
                                onStartSocketServer = { viewModel.startWifiDirectSocketServer() },
                                onPushPairOverSocket = { pair, ip ->
                                    viewModel.pushPairOverWifiDirectSocket(pair, ip)
                                }
                            )

                            3 -> FullAuditLogsTab(
                                localLogs = localLogs,
                                cloudLogsState = cloudLogsState,
                                selectedLevelFilter = selectedLogLevelFilter,
                                selectedTransportFilter = selectedTransportFilter,
                                searchQuery = logSearchQuery,
                                onSelectLevelFilter = { lvl -> viewModel.setLogLevelFilter(lvl) },
                                onSelectTransportFilter = { tr -> viewModel.setTransportFilter(tr) },
                                onSearchQueryChange = { q -> viewModel.setLogSearchQuery(q) },
                                onClearLocalLogs = { viewModel.clearLocalAuditLogs() },
                                onBuildExportReport = { viewModel.buildExportableAuditLogReport() }
                            )
                        }
                    }
                }
            }
        }
    }
}
