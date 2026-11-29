package com.example.data

import android.content.Context
import androidx.room.Dao
import androidx.room.Database
import androidx.room.Entity
import androidx.room.Insert
import androidx.room.OnConflictStrategy
import androidx.room.PrimaryKey
import androidx.room.Query
import androidx.room.Room
import androidx.room.RoomDatabase
import kotlinx.coroutines.flow.Flow

@Entity(tableName = "local_sync_logs")
data class LocalSyncLogEntity(
    @PrimaryKey(autoGenerate = true) val localId: Long = 0L,
    val pairId: String,
    val pairName: String,
    val level: String, // INFO, SUCCESS, CONFLICT, WARN, ERROR
    val transport: String, // CLOUD, WIFI_DIRECT, LOCAL_ENGINE
    val action: String,
    val fileName: String,
    val details: String,
    val deviceName: String,
    val bytesTransferred: Long,
    val timestampEpochMs: Long = System.currentTimeMillis()
)

@Entity(tableName = "local_watched_files", primaryKeys = ["pairId", "relativePath"])
data class LocalWatchedFileEntity(
    val pairId: String,
    val relativePath: String,
    val fileName: String,
    val mimeType: String,
    val sizeBytes: Long,
    val lastModifiedEpochMs: Long,
    val sha256Hash: String,
    val localUriOrPath: String,
    val contentPreview: String,
    val lastSyncedEpochMs: Long,
    val lastWinnerDevice: String
)

@Dao
interface LocalSyncDao {
    @Query("SELECT * FROM local_sync_logs ORDER BY timestampEpochMs DESC LIMIT 500")
    fun observeAllLogs(): Flow<List<LocalSyncLogEntity>>

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun insertLog(log: LocalSyncLogEntity)

    @Query("DELETE FROM local_sync_logs")
    suspend fun clearAllLogs()

    @Query("SELECT * FROM local_watched_files ORDER BY lastModifiedEpochMs DESC")
    fun observeAllWatchedFiles(): Flow<List<LocalWatchedFileEntity>>

    @Query("SELECT * FROM local_watched_files WHERE pairId = :pairId ORDER BY fileName ASC")
    suspend fun getFilesForPair(pairId: String): List<LocalWatchedFileEntity>

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun upsertWatchedFile(file: LocalWatchedFileEntity)

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun upsertWatchedFiles(files: List<LocalWatchedFileEntity>)

    @Query("DELETE FROM local_watched_files WHERE pairId = :pairId")
    suspend fun deleteFilesForPair(pairId: String)

    @Query("DELETE FROM local_watched_files WHERE pairId = :pairId AND relativePath = :relativePath")
    suspend fun deleteWatchedFile(pairId: String, relativePath: String)
}

@Database(
    entities = [LocalSyncLogEntity::class, LocalWatchedFileEntity::class],
    version = 1,
    exportSchema = false
)
abstract class LocalSyncDatabase : RoomDatabase() {
    abstract fun localSyncDao(): LocalSyncDao

    companion object {
        @Volatile
        private var INSTANCE: LocalSyncDatabase? = null

        fun getInstance(context: Context): LocalSyncDatabase {
            return INSTANCE ?: synchronized(this) {
                INSTANCE ?: Room.databaseBuilder(
                    context.applicationContext,
                    LocalSyncDatabase::class.java,
                    "syncpulse_local.db"
                )
                    .fallbackToDestructiveMigration(true)
                    .build()
                    .also { INSTANCE = it }
            }
        }
    }
}
