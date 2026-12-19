/*
 * SPDX-FileCopyrightText: 2026 lesphotos fork
 * SPDX-License-Identifier: Apache-2.0
 */

package com.dot.gallery.cloud.lesphotos

import android.content.Context
import android.graphics.Bitmap
import android.graphics.ImageDecoder
import android.media.MediaMetadataRetriever
import android.net.Uri
import android.os.Build
import android.os.ParcelFileDescriptor
import android.util.Size
import androidx.core.net.toUri
import com.dot.gallery.cloud.core.CloudAlbum
import com.dot.gallery.cloud.core.CloudAuthToken
import com.dot.gallery.cloud.core.CloudServerConfig
import com.dot.gallery.cloud.core.CloudServerInfo
import com.dot.gallery.cloud.core.CloudStorageInfo
import com.dot.gallery.cloud.core.ConnectionState
import com.dot.gallery.cloud.core.Disconnectable
import com.dot.gallery.cloud.core.ProviderCapability
import com.dot.gallery.cloud.core.ProviderType
import com.dot.gallery.cloud.core.SyncState
import com.dot.gallery.cloud.core.ThumbnailSize
import com.dot.gallery.cloud.core.capabilities.BulkThumbnailProvider
import com.dot.gallery.cloud.core.capabilities.RemoteAlbumCopyResult
import com.dot.gallery.cloud.core.capabilities.RemoteAlbumCopyState
import com.dot.gallery.cloud.core.capabilities.RemoteAlbumWriteProvider
import com.dot.gallery.cloud.core.capabilities.RemoteMediaProvider
import com.dot.gallery.cloud.core.capabilities.RemoteNameConflictPolicy
import com.dot.gallery.cloud.core.capabilities.SyncDelta
import com.dot.gallery.cloud.data.dao.CloudMediaDao
import com.dot.gallery.cloud.data.entity.CloudMediaEntity
import com.dot.gallery.cloud.network.LanBindingSocketFactory
import com.dot.gallery.core.Resource
import com.dot.gallery.core.util.openUnredactedFileDescriptor
import com.dot.gallery.feature_node.domain.model.Media
import com.dot.gallery.feature_node.domain.util.getUri
import com.dot.gallery.feature_node.presentation.util.printDebug
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.withContext
import java.util.zip.ZipInputStream
import okhttp3.HttpUrl.Companion.toHttpUrl
import okhttp3.Interceptor
import okhttp3.MediaType
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.MediaType.Companion.toMediaTypeOrNull
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.Response
import okio.BufferedSink
import okio.source
import org.json.JSONArray
import org.json.JSONObject
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.IOException
import java.io.InputStream
import java.security.MessageDigest
import java.time.Instant
import java.time.LocalDate
import java.time.LocalDateTime
import java.time.ZoneId
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import kotlin.math.max
import kotlin.math.min
import kotlin.math.roundToInt

private val JSON_TYPE = "application/json".toMediaType()
private const val FEED_PAGE = 1000
private const val THUMB_PX = 400
private const val PREVIEW_PX = 1400
private const val NEW_MOMENT = "new:"

class LesphotosHttpException(val code: Int, detail: String) : IOException("$code $detail")

/**
 * A lesphotos server, spoken to in its own API (`/api`, see the server's app.py).
 *
 * - The server's change feed is the only way photos reach Room: [pull] reads it from
 *   the last number seen, writes each page into Room, then remembers the new number.
 *   Deletions arrive as rows marked gone; there is no full re-listing except when the
 *   server's numbering starts over (a new "epoch") or Room has lost the rows.
 * - A moment (a folder on the server) is shown as an album. Moving into an album moves
 *   the file on the server; a new album is a new moment.
 * - Backup computes SHA-256 once per file, makes the thumbnail and preview here (the
 *   NAS never decodes), then streams the original. Reads ask for the unredacted file so
 *   GPS survives and the bytes match what other backup tools sent.
 * - "Delete" is trash on the server; only the NAS owner empties it.
 */
class LesphotosProvider(
    private val context: Context,
    private val cloudMediaDao: CloudMediaDao
) : RemoteMediaProvider, RemoteAlbumWriteProvider, BulkThumbnailProvider, Disconnectable {

    override val providerType = ProviderType.LESPHOTOS
    override val displayName = ProviderType.LESPHOTOS.displayName
    override val maxConcurrentUploads = 2
    override val requiresUploadChecksum = false

    override val capabilities: Set<ProviderCapability> = setOf(
        ProviderCapability.REMOTE_ASSETS,
        ProviderCapability.REMOTE_ALBUMS,
        ProviderCapability.SYNC,
        ProviderCapability.ALBUM_WRITE,
        ProviderCapability.FAVORITE,
        ProviderCapability.TRASH
    )

    private val _connectionState = MutableStateFlow(ConnectionState.DISCONNECTED)
    override val connectionState: StateFlow<ConnectionState> = _connectionState.asStateFlow()

    @Volatile private var config: CloudServerConfig? = null
    @Volatile private var api: String = ""
    @Volatile private var token: String? = null
    private val loginLock = Any()

    /** Photos the server has no thumbnail for: made here on first view, then sent. */
    private val missingThumbs: MutableSet<String> = ConcurrentHashMap.newKeySet()
    private val thumbLocks = ConcurrentHashMap<String, Mutex>()
    // Making a thumbnail downloads and decodes an original: two at a time, or a
    // list of videos (an offline download) runs the phone out of memory.
    private val thumbMaking = Semaphore(2)
    // Tried this session and could not be made or sent: don't download it again.
    private val thumbGaveUp: MutableSet<String> = ConcurrentHashMap.newKeySet()
    private val hashCache = ConcurrentHashMap<String, String>()
    private val idsByHash = ConcurrentHashMap<String, String>()

    private val feedLock = Mutex()
    /** Ids seen during a listing that started at 0, for pruning Room at its end. */
    private var fullPassSeen: HashSet<String>? = null
    private var fullPassEpoch: String? = null

    private val prefs by lazy { context.getSharedPreferences("lesphotos", Context.MODE_PRIVATE) }

    private val client: OkHttpClient = OkHttpClient.Builder()
        .socketFactory(LanBindingSocketFactory(context))
        .addInterceptor(Interceptor { chain -> authorize(chain) })
        .connectTimeout(30, TimeUnit.SECONDS)
        .readTimeout(120, TimeUnit.SECONDS)
        .writeTimeout(300, TimeUnit.SECONDS)
        .build()

    override val isAvailable: Boolean
        get() = config != null && _connectionState.value == ConnectionState.CONNECTED

    // === Connection ===

    override fun configure(config: CloudServerConfig) {
        if (this.config?.username != config.username) token = null
        this.config = config
        api = apiBase(config.serverUrl)
    }

    override fun disconnect() {
        _connectionState.value = ConnectionState.DISCONNECTED
        config = null
        token = null
        api = ""
        missingThumbs.clear()
        idsByHash.clear()
        fullPassSeen = null
        fullPassEpoch = null
    }

    override suspend fun testConnection(config: CloudServerConfig): Result<CloudServerInfo> = io {
        val base = apiBase(config.serverUrl)
        val health = client.newCall(Request.Builder().url("$base/health").build()).execute().use { r ->
            if (!r.isSuccessful) throw IOException("No lesphotos server at $base (${r.code})")
            JSONObject(r.body.string())
        }
        if (health.optInt("api") < 2) throw IOException("This lesphotos server is too old: it needs API 2")
        login(config, base)
        val version = health.optString("version")
        CloudServerInfo(version = version, serverName = "lesphotos $version")
    }

    override suspend fun authenticate(config: CloudServerConfig): Result<CloudAuthToken> {
        if (this.config == null) configure(config)
        _connectionState.value = ConnectionState.AUTHENTICATING
        return io {
            val fresh = login(config, apiBase(config.serverUrl))
            token = fresh
            refreshMissingThumbs()
            fresh
        }.onSuccess {
            _connectionState.value = ConnectionState.CONNECTED
        }.onFailure {
            _connectionState.value = ConnectionState.ERROR
        }.map { CloudAuthToken(accessToken = it, userId = config.username) }
    }

    private fun apiBase(url: String): String =
        url.trim().trimEnd('/').removeSuffix("/api").trimEnd('/') + "/api"

    private fun login(cfg: CloudServerConfig, base: String): String {
        val body = JSONObject()
            .put("username", cfg.username.orEmpty())
            .put("password", cfg.password.orEmpty())
            .toString().toRequestBody(JSON_TYPE)
        client.newCall(Request.Builder().url("$base/login").post(body).build()).execute().use { r ->
            if (r.code == 401) throw LesphotosHttpException(401, "wrong username or password")
            if (!r.isSuccessful) throw LesphotosHttpException(r.code, "login failed")
            return JSONObject(r.body.string()).getString("token")
        }
    }

    /** Adds the token; on a 401 logs in again once with the saved password. */
    private fun authorize(chain: Interceptor.Chain): Response {
        val request = chain.request()
        if (request.url.encodedPath.endsWith("/login")) return chain.proceed(request)
        val sent = token
        val response = chain.proceed(request.withToken(sent))
        if (response.code != 401) return response
        val cfg = config ?: return response
        val fresh = synchronized(loginLock) {
            if (token != null && token != sent) token
            else runCatching { login(cfg, api) }.getOrNull()?.also { token = it }
        } ?: return response
        response.close()
        return chain.proceed(request.withToken(fresh))
    }

    private fun Request.withToken(t: String?): Request =
        if (t == null) this else newBuilder().header("Authorization", "Bearer $t").build()

    override fun getAuthHeaders(): Map<String, String> =
        token?.let { mapOf("Authorization" to "Bearer $it") } ?: emptyMap()

    override suspend fun getServerVersion(): Result<String> = io {
        get("/health").getString("version")
    }

    override suspend fun getStorageInfo(): Result<CloudStorageInfo> =
        Result.failure(UnsupportedOperationException("lesphotos does not report storage"))

    // === Requests ===

    private suspend fun <T> io(block: suspend () -> T): Result<T> = try {
        Result.success(withContext(Dispatchers.IO) { block() })
    } catch (e: CancellationException) {
        throw e
    } catch (e: Exception) {
        Result.failure(e)
    }

    private fun send(method: String, path: String, json: JSONObject? = null): JSONObject {
        val body = json?.toString()?.toRequestBody(JSON_TYPE)
        val request = Request.Builder().url("$api$path").method(method, body).build()
        client.newCall(request).execute().use { r ->
            val text = r.body.string()
            if (!r.isSuccessful) {
                val detail = runCatching { JSONObject(text).optString("detail") }.getOrNull()
                    ?.takeIf { it.isNotBlank() } ?: text.take(200)
                throw LesphotosHttpException(r.code, detail)
            }
            return if (text.isBlank()) JSONObject() else JSONObject(text)
        }
    }

    private fun get(path: String) = send("GET", path)
    private fun post(path: String, json: JSONObject) = send("POST", path, json)

    /**
     * The server keeps thumbnails in zips of 500 ("shards", in the order they were made,
     * so the highest numbers hold the newest photos) and lists which photos each holds.
     * Fetch only the shards that hold enough of what is missing, newest first, and keep
     * just the wanted entries as the zip streams in. One request per 500 photos instead of
     * 500 requests: what matters away from home, where each request costs a round trip.
     */
    override suspend fun fetchThumbnailsInBulk(
        wanted: Set<String>,
        store: suspend (remoteId: String, bytes: ByteArray) -> Boolean
    ): Int {
        var stored = 0
        io {
            val left = wanted.toHashSet()
            val shards = get("/thumbs/shards?members=1").optJSONArray("shards") ?: JSONArray()
            val order = (0 until shards.length()).map { shards.getJSONObject(it) }
                .sortedByDescending { it.optInt("shard") }
            for (shard in order) {
                if (left.isEmpty()) break
                val ids = shard.optJSONArray("ids") ?: continue
                var useful = 0
                for (i in 0 until ids.length()) if (ids.optString(i) in left) useful++
                // A few photos are cheaper one by one than a whole ~9 MB zip.
                if (useful == 0 || useful * 10 < ids.length()) continue
                val n = shard.optInt("shard")
                try {
                    val request = Request.Builder().url("$api/thumbs/shards/$n").build()
                    client.newCall(request).execute().use { r ->
                        if (!r.isSuccessful) return@use
                        // Read entry by entry: a zip still being added to on the server
                        // (the newest shard) may end early; what arrived is still good.
                        ZipInputStream(r.body.byteStream()).use { zip ->
                            while (true) {
                                currentCoroutineContext().ensureActive()
                                val entry = zip.nextEntry ?: break
                                if (entry.name !in left) continue
                                val bytes = zip.readBytes()
                                if (bytes.isNotEmpty() && store(entry.name, bytes)) {
                                    left.remove(entry.name)
                                    missingThumbs.remove(entry.name)
                                    stored++
                                }
                            }
                        }
                    }
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    printDebug("Lesphotos: shard $n stopped early: ${e.message}")
                }
            }
        }.onFailure { printDebug("Lesphotos: bulk thumbnails unavailable: ${it.message}") }
        return stored
    }

    private fun putBytes(path: String, bytes: ByteArray) {
        val type = if (bytes.isWebp()) "image/webp" else "image/jpeg"
        val request = Request.Builder().url("$api$path").put(bytes.toRequestBody(type.toMediaType())).build()
        client.newCall(request).execute().use { r ->
            if (!r.isSuccessful) throw LesphotosHttpException(r.code, "could not store $path")
        }
    }

    private fun requireConfigId(): Long =
        config?.id ?: throw IllegalStateException("lesphotos is not configured")

    private fun ids(list: List<String>) = JSONObject().put("ids", JSONArray(list))

    // === The change feed ===

    private class Pulled(val items: List<CloudMediaEntity>, val gone: List<String>, val more: Boolean)

    private fun key(name: String) = "${config?.id ?: 0}.$name"

    /**
     * Reads the feed until [wanted] photos arrived or it is caught up, writing every page
     * into Room before remembering where it got to, so an interrupted read loses nothing.
     */
    private suspend fun pull(wanted: Int): Pulled = feedLock.withLock {
        withContext(Dispatchers.IO) {
            val configId = requireConfigId()
            var seq = prefs.getLong(key("seq"), 0L)
            var knownEpoch = prefs.getString(key("epoch"), null)
            if (seq > 0 && fullPassSeen == null &&
                (knownEpoch == null || cloudMediaDao.countByConfig(configId) == 0)
            ) {
                seq = 0 // an earlier full listing never finished, or Room was cleared
                knownEpoch = null
            }
            val items = ArrayList<CloudMediaEntity>()
            val gone = ArrayList<String>()
            var more = true
            while (more && items.size < wanted) {
                if (seq == 0L && fullPassSeen == null) {
                    fullPassSeen = HashSet()
                    fullPassEpoch = null
                }
                val page = get("/changes?since=$seq&limit=$FEED_PAGE")
                val epoch = page.getString("epoch")
                val expected = knownEpoch ?: fullPassEpoch
                if (expected != null && epoch != expected) {
                    printDebug("LesphotosProvider: server epoch changed, listing everything again")
                    seq = 0
                    knownEpoch = null
                    fullPassSeen = HashSet()
                    fullPassEpoch = epoch
                    prefs.edit().remove(key("epoch")).putLong(key("seq"), 0L).apply()
                    continue
                }
                if (fullPassSeen != null && fullPassEpoch == null) fullPassEpoch = epoch
                val rows = page.getJSONArray("rows")
                val pageItems = ArrayList<CloudMediaEntity>(rows.length())
                val pageGone = ArrayList<String>()
                for (i in 0 until rows.length()) {
                    val row = rows.getJSONObject(i)
                    val id = row.getString("id")
                    if (row.optInt("gone") == 1) {
                        pageGone += id
                        fullPassSeen?.remove(id)
                        missingThumbs.remove(id)
                    } else {
                        pageItems += row.toEntity(configId)
                        fullPassSeen?.add(id)
                        if (row.optInt("thumb") == 1) missingThumbs.remove(id) else missingThumbs.add(id)
                    }
                }
                if (pageItems.isNotEmpty()) cloudMediaDao.insertAll(pageItems)
                if (pageGone.isNotEmpty()) cloudMediaDao.deleteByRemoteIds(providerType, configId, pageGone)
                items += pageItems
                gone += pageGone
                seq = page.getLong("next")
                more = page.getBoolean("more")
                val edit = prefs.edit().putLong(key("seq"), seq)
                if (!more) {
                    fullPassSeen?.let { seen ->
                        cloudMediaDao.deleteMissingRemoteMedia(configId, providerType, seen)
                        edit.putString(key("epoch"), fullPassEpoch ?: epoch)
                    }
                    fullPassSeen = null
                    fullPassEpoch = null
                }
                edit.apply()
            }
            Pulled(items, gone, more)
        }
    }

    private fun JSONObject.toEntity(configId: Long): CloudMediaEntity {
        val id = getString("id")
        val path = getString("path")
        val name = path.substringAfterLast('/')
        val video = optInt("video") == 1
        val taken = parseLocalTime(optString("taken"))
        val seconds = optDouble("duration", 0.0).takeUnless { it.isNaN() } ?: 0.0
        return CloudMediaEntity(
            remoteId = id,
            providerType = ProviderType.LESPHOTOS,
            serverConfigId = configId,
            label = name,
            path = path,
            relativePath = path.substringBeforeLast('/', ""),
            mimeType = mimeTypeFor(name, video),
            timestamp = taken,
            takenTimestamp = taken.takeIf { it > 0 },
            size = optLong("size"),
            width = optInt("w"),
            height = optInt("h"),
            duration = if (video) (seconds * 1000).roundToInt().toString() else null,
            favorite = optInt("fav") == 1,
            syncState = SyncState.REMOTE_ONLY,
            thumbnailUrl = "$api/photos/$id/thumb",
            originalUrl = "$api/photos/$id/original",
            lastSyncedAt = taken
        )
    }

    override fun getRemoteAssets(page: Int, pageSize: Int): Flow<Resource<List<CloudMediaEntity>>> = flow {
        try {
            emit(Resource.Success(pull(pageSize).items))
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            emit(Resource.Error(e.message ?: "Could not read the lesphotos feed"))
        }
    }

    override suspend fun getSyncDelta(timestamp: Long, reconcileIndex: Boolean): Result<SyncDelta> = io {
        // Rows are already in Room when pull returns; the caller writes them again, so
        // only a sample is handed back (enough for "something changed").
        val items = ArrayList<CloudMediaEntity>()
        val gone = ArrayList<String>()
        do {
            val pulled = pull(FEED_PAGE)
            if (items.size < FEED_PAGE) items += pulled.items.take(FEED_PAGE - items.size)
            gone += pulled.gone
        } while (pulled.more)
        SyncDelta(items = items, deletedRemoteIds = gone)
    }

    private suspend fun refreshFeed() {
        runCatching { do { val p = pull(FEED_PAGE) } while (p.more) }
            .onFailure { printDebug("LesphotosProvider: feed refresh failed: ${it.message}") }
    }

    private fun refreshMissingThumbs() {
        runCatching {
            val pending = get("/pending?limit=1000").getJSONArray("pending")
            for (i in 0 until pending.length()) missingThumbs += pending.getJSONObject(i).getString("id")
        }
    }

    override fun getRemoteFavorites(): Flow<Resource<List<CloudMediaEntity>>> = flow {
        val configId = config?.id
        val rows = cloudMediaDao.getFavoritesByProvider(providerType).first()
            .filter { it.serverConfigId == configId }
        emit(Resource.Success(rows))
    }

    // Trash on the server is a folder only the NAS owner empties; it is not listed here.
    override fun getRemoteTrashed(): Flow<Resource<List<CloudMediaEntity>>> =
        flow { emit(Resource.Success(emptyList())) }

    override fun getRemoteArchived(): Flow<Resource<List<CloudMediaEntity>>> =
        flow { emit(Resource.Success(emptyList())) }

    override suspend fun search(query: String): Result<List<CloudMediaEntity>> = io {
        val q = query.trim()
        if (q.isEmpty()) emptyList() else cloudMediaDao.searchPathInConfig(requireConfigId(), q)
    }

    // === Moments as albums ===

    private fun albumName(folder: String) = folder.substringAfterLast('/')

    override fun getRemoteAlbums(): Flow<Resource<List<CloudAlbum>>> = flow {
        try {
            val configId = requireConfigId()
            val moments = withContext(Dispatchers.IO) { get("/moments").getJSONArray("moments") }
            val albums = (0 until moments.length()).map { i ->
                val m = moments.getJSONObject(i)
                val folder = m.getString("folder")
                val date = parseDay(m.optString("date"))
                CloudAlbum(
                    remoteId = folder,
                    providerType = providerType,
                    serverConfigId = configId,
                    name = albumName(folder),
                    assetCount = m.optInt("count"),
                    thumbnailAssetId = m.optString("cover").takeIf { it.isNotBlank() },
                    createdAt = date,
                    updatedAt = date
                )
            }
            emit(Resource.Success(albums))
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            emit(Resource.Error(e.message ?: "Could not list moments"))
        }
    }

    override fun getRemoteAlbumMedia(albumId: String): Flow<Resource<List<CloudMediaEntity>>> = flow {
        try {
            emit(Resource.Success(cloudMediaDao.getInFolder(requireConfigId(), albumId)))
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            emit(Resource.Error(e.message ?: "Could not read moment"))
        }
    }

    /**
     * A moment needs photos to exist (it is a folder named after its first day), so a
     * new album is only a name until [addToAlbum] moves photos into it.
     */
    override suspend fun createAlbum(name: String): Result<CloudAlbum> {
        val label = name.trim()
        if (label.isEmpty()) return Result.failure(IllegalArgumentException("A moment needs a name"))
        return Result.success(
            CloudAlbum(
                remoteId = NEW_MOMENT + label,
                providerType = providerType,
                serverConfigId = config?.id ?: 0L,
                name = label,
                assetCount = 0
            )
        )
    }

    override suspend fun addToAlbum(albumId: String, assetIds: List<String>): Result<Unit> = io {
        if (assetIds.isEmpty()) return@io
        if (albumId.startsWith(NEW_MOMENT)) {
            val configId = requireConfigId()
            val firstDay = assetIds
                .mapNotNull { cloudMediaDao.getByRemoteId(it, providerType, configId)?.timestamp }
                .filter { it > 0 }
                .minOrNull()
                ?.let { java.time.Instant.ofEpochMilli(it).atZone(ZoneId.systemDefault()).toLocalDate() }
                ?: LocalDate.now()
            post(
                "/moments",
                ids(assetIds).put("label", albumId.removePrefix(NEW_MOMENT)).put("date", firstDay.toString())
            )
        } else {
            post("/photos/move", ids(assetIds).put("folder", albumId))
        }
        refreshFeed()
    }

    override suspend fun renameAlbum(remoteAlbumId: String, newName: String): Result<CloudAlbum> = io {
        val folder = post(
            "/moments/rename",
            JSONObject().put("folder", remoteAlbumId).put("label", newName.trim())
        ).getString("folder")
        refreshFeed()
        CloudAlbum(
            remoteId = folder,
            providerType = providerType,
            serverConfigId = requireConfigId(),
            name = albumName(folder),
            assetCount = cloudMediaDao.getInFolder(requireConfigId(), folder).size
        )
    }

    override suspend fun copyToAlbum(
        media: Media,
        remoteAlbumId: String,
        conflictPolicy: RemoteNameConflictPolicy,
        checksum: String?,
        continuationRemoteId: String?
    ): RemoteAlbumCopyResult {
        val remoteId = continuationRemoteId ?: uploadAsset(media, null).getOrElse {
            return RemoteAlbumCopyResult(
                RemoteAlbumCopyState.FAILED,
                message = it.message ?: "Upload failed",
                retryable = it.isRetryable()
            )
        }.remoteId
        return addToAlbum(remoteAlbumId, listOf(remoteId)).fold(
            onSuccess = { RemoteAlbumCopyResult(RemoteAlbumCopyState.COPIED, remoteId = remoteId) },
            onFailure = {
                RemoteAlbumCopyResult(
                    RemoteAlbumCopyState.ATTACH_PENDING,
                    remoteId = remoteId,
                    message = it.message ?: "Could not move into the moment",
                    retryable = it.isRetryable()
                )
            }
        )
    }

    private fun Throwable.isRetryable(): Boolean {
        val code = (this as? LesphotosHttpException)?.code ?: return true
        return code == 408 || code == 429 || code >= 500
    }

    // === Single photos ===

    override suspend fun toggleFavorite(remoteId: String, favorite: Boolean): Result<Unit> = io {
        post("/photos/favorite", ids(listOf(remoteId)).put("value", favorite))
        cloudMediaDao.updateFavorite(remoteId, providerType, requireConfigId(), favorite)
    }

    override suspend fun trashAsset(remoteId: String): Result<Unit> = io {
        post("/photos/trash", ids(listOf(remoteId)))
        cloudMediaDao.delete(remoteId, providerType, requireConfigId())
    }

    /** Never deletes on the server: the photo goes to its trash folder like [trashAsset]. */
    override suspend fun deleteAsset(remoteId: String): Result<Unit> = trashAsset(remoteId)

    override suspend fun restoreAsset(remoteId: String): Result<Unit> = unsupported("Restoring from trash")
    override suspend fun emptyTrash(): Result<Unit> = unsupported("Emptying the trash")
    override suspend fun restoreAllTrash(): Result<Unit> = unsupported("Restoring from trash")
    override suspend fun toggleArchive(remoteId: String, archived: Boolean): Result<Unit> = unsupported("Archive")

    private fun <T> unsupported(what: String): Result<T> =
        Result.failure(UnsupportedOperationException("$what is done on the NAS for lesphotos"))

    // === Pixels ===

    override fun getThumbnailUrl(remoteId: String, size: ThumbnailSize): String {
        // Blank sends the image loader to getVideoThumbnailBytes, which makes one here.
        if (remoteId in missingThumbs) return ""
        return when (size) {
            ThumbnailSize.THUMBNAIL -> "$api/photos/$remoteId/thumb"
            ThumbnailSize.PREVIEW -> "$api/photos/$remoteId/preview"
        }
    }

    /**
     * What the viewer and player stream. For an MP4 whose index sits at the end the
     * server moves the index to the front on the fly; anything else is the original.
     */
    override fun getOriginalUrl(remoteId: String): String = "$api/photos/$remoteId/play"

    override suspend fun downloadAsset(remoteId: String): Result<Uri> = io {
        val request = Request.Builder().url("$api/photos/$remoteId/original").build()
        client.newCall(request).execute().use { r ->
            if (!r.isSuccessful) throw LesphotosHttpException(r.code, "download failed")
            val name = r.header("Content-Disposition")
                ?.substringAfter("filename=", "")?.trim('"', ' ')
                ?.substringAfterLast('/')?.takeIf { it.isNotBlank() }
                ?: remoteId
            val file = File(context.cacheDir, "lesphotos_${remoteId.take(8)}_$name")
            r.body.byteStream().use { input -> file.outputStream().use { input.copyTo(it) } }
            file.toUri()
        }
    }

    /**
     * A thumbnail for a photo the server has none of (it arrived by another route and
     * the NAS has not made one): decoded here from the original, sent to the server so
     * no one has to do it again, and shown.
     */
    override suspend fun getVideoThumbnailBytes(remoteId: String, size: ThumbnailSize): ByteArray? =
        withContext(Dispatchers.IO) {
            val lock = thumbLocks.getOrPut(remoteId) { Mutex() }
            lock.withLock {
                try {
                    if (remoteId !in missingThumbs) return@withLock fetchDerivative(remoteId, size)
                    if (remoteId in thumbGaveUp) return@withLock null
                    val entity = cloudMediaDao.getByRemoteId(remoteId, providerType, requireConfigId())
                    val video = entity?.mimeType?.startsWith("video/") == true
                    val made = thumbMaking.withPermit {
                        val preview = (if (video) videoFrame(remoteId) else remoteImage(remoteId))
                            ?: return@withPermit null
                        encode(preview) to encode(scaled(preview, THUMB_PX))
                    }
                    if (made == null) {
                        thumbGaveUp += remoteId
                        return@withLock null
                    }
                    val (previewBytes, thumbBytes) = made
                    runCatching {
                        putBytes("/photos/$remoteId/preview", previewBytes)
                        putBytes("/photos/$remoteId/thumb", thumbBytes)
                        missingThumbs.remove(remoteId)
                    }.onFailure {
                        thumbGaveUp += remoteId
                        printDebug("LesphotosProvider: could not send thumbnail: ${it.message}")
                    }
                    if (size == ThumbnailSize.THUMBNAIL) thumbBytes else previewBytes
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    thumbGaveUp += remoteId
                    printDebug("LesphotosProvider: no thumbnail for $remoteId: ${e.message}")
                    null
                } catch (e: OutOfMemoryError) {
                    // A huge original: no thumbnail is better than the app closing.
                    thumbGaveUp += remoteId
                    null
                } finally {
                    thumbLocks.remove(remoteId)
                }
            }
        }

    private fun fetchDerivative(remoteId: String, size: ThumbnailSize): ByteArray? {
        val url = getThumbnailUrl(remoteId, size).ifBlank { return null }
        client.newCall(Request.Builder().url(url).build()).execute().use { r ->
            return if (r.isSuccessful) r.body.bytes() else null
        }
    }

    private fun remoteImage(remoteId: String): Bitmap? {
        val file = File(context.cacheDir, "lesphotos_thumbsrc_$remoteId")
        try {
            client.newCall(Request.Builder().url("$api/photos/$remoteId/original").build()).execute().use { r ->
                if (!r.isSuccessful) return null
                r.body.byteStream().use { input -> file.outputStream().use { input.copyTo(it) } }
            }
            return decodeScaled(ImageDecoder.createSource(file), PREVIEW_PX)
        } finally {
            file.delete()
        }
    }

    private fun videoFrame(remoteId: String): Bitmap? {
        val retriever = MediaMetadataRetriever()
        return try {
            retriever.setDataSource(getOriginalUrl(remoteId), getAuthHeaders())
            // Ask for a small frame: a full 4K frame is 33 MB per video.
            val w = retriever.extractMetadata(MediaMetadataRetriever.METADATA_KEY_VIDEO_WIDTH)?.toIntOrNull() ?: 0
            val h = retriever.extractMetadata(MediaMetadataRetriever.METADATA_KEY_VIDEO_HEIGHT)?.toIntOrNull() ?: 0
            val frame = if (w > 0 && h > 0) {
                val s = min(1f, PREVIEW_PX.toFloat() / max(w, h))
                retriever.getScaledFrameAtTime(
                    1_000_000, MediaMetadataRetriever.OPTION_CLOSEST_SYNC,
                    max(1, (w * s).roundToInt()), max(1, (h * s).roundToInt())
                )
            } else {
                retriever.getFrameAtTime(1_000_000, MediaMetadataRetriever.OPTION_CLOSEST_SYNC)
            } ?: retriever.frameAtTime
            frame?.let { scaled(it, PREVIEW_PX) }
        } finally {
            retriever.release()
        }
    }

    private fun decodeScaled(source: ImageDecoder.Source, maxSide: Int): Bitmap =
        ImageDecoder.decodeBitmap(source) { decoder, info, _ ->
            val w = info.size.width
            val h = info.size.height
            val scale = min(1f, maxSide.toFloat() / max(w, h))
            decoder.setTargetSize(max(1, (w * scale).roundToInt()), max(1, (h * scale).roundToInt()))
            decoder.allocator = ImageDecoder.ALLOCATOR_SOFTWARE
        }

    private fun scaled(bitmap: Bitmap, maxSide: Int): Bitmap {
        val longest = max(bitmap.width, bitmap.height)
        if (longest <= maxSide) return bitmap
        val scale = maxSide.toFloat() / longest
        return Bitmap.createScaledBitmap(
            bitmap,
            max(1, (bitmap.width * scale).roundToInt()),
            max(1, (bitmap.height * scale).roundToInt()),
            true
        )
    }

    private fun encode(bitmap: Bitmap): ByteArray {
        val out = ByteArrayOutputStream()
        @Suppress("DEPRECATION")
        val format = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) {
            Bitmap.CompressFormat.WEBP_LOSSY
        } else Bitmap.CompressFormat.JPEG
        bitmap.compress(format, 80, out)
        return out.toByteArray()
    }

    private fun ByteArray.isWebp() = size > 12 &&
        this[0] == 'R'.code.toByte() && this[8] == 'W'.code.toByte()

    // === Backup ===

    private fun deviceId(): String = prefs.getString("device", null) ?: synchronized(this) {
        prefs.getString("device", null) ?: ("android-" + UUID.randomUUID()).also {
            prefs.edit().putString("device", it).apply()
        }
    }

    private fun openOriginal(uri: Uri): InputStream {
        val pfd = context.openUnredactedFileDescriptor(uri)
            ?: throw IOException("Cannot open $uri")
        return ParcelFileDescriptor.AutoCloseInputStream(pfd)
    }

    private fun sha256(media: Media): String {
        val uri = media.getUri()
        val cacheKey = "$uri|${media.size}|${media.timestamp}"
        hashCache[cacheKey]?.let { return it }
        val digest = MessageDigest.getInstance("SHA-256")
        openOriginal(uri).use { input ->
            val buffer = ByteArray(256 * 1024)
            while (true) {
                val read = input.read(buffer)
                if (read < 0) break
                digest.update(buffer, 0, read)
            }
        }
        return digest.digest().joinToString("") { "%02x".format(it) }.also { hashCache[cacheKey] = it }
    }

    /** Preview and thumbnail of a photo on this phone, or null if it cannot be decoded. */
    private fun localDerivatives(media: Media): Pair<ByteArray, ByteArray>? = runCatching {
        val uri = media.getUri()
        val preview = if (media.mimeType.startsWith("video/")) {
            scaled(context.contentResolver.loadThumbnail(uri, Size(PREVIEW_PX, PREVIEW_PX), null), PREVIEW_PX)
        } else {
            decodeScaled(ImageDecoder.createSource(context.contentResolver, uri), PREVIEW_PX)
        }
        encode(scaled(preview, THUMB_PX)) to encode(preview)
    }.onFailure { printDebug("LesphotosProvider: no local thumbnail for ${media.label}: ${it.message}") }
        .getOrNull()

    // The server's own list (media_info.PHOTO_EXTS / VIDEO_EXTS): RAW and the rest get 400.
    override fun acceptsForBackup(media: Media): Boolean =
        media.label.substringAfterLast('.', "").lowercase() in SERVER_EXTS

    override suspend fun uploadAsset(localMedia: Media, targetPath: String?): Result<CloudMediaEntity> = io {
        val configId = requireConfigId()
        val local = localMedia.id.toString()
        val device = deviceId()

        // Sent from this phone before (the cheap check, no reading of the file)?
        post("/upload/check", JSONObject().put("device", device).put("local", JSONArray().put(local)))
            .optJSONObject("uploaded")?.optString(local)?.takeIf { it.isNotBlank() }
            ?.let { return@io uploadedEntity(it, localMedia, configId) }

        // The same photo with different bytes, e.g. a Google Takeout copy (its
        // metadata is rewritten): same file name, taken within a day.
        val taken = localMedia.takenTimestamp?.takeIf { it > 0 } ?: (localMedia.timestamp * 1000L)
        val named = JSONObject().put("local", local).put("name", localMedia.label)
            .put("taken", localWallTime(taken))
        post("/upload/check", JSONObject().put("device", device).put("named", JSONArray().put(named)))
            .optJSONObject("named")?.optString(local)?.takeIf { it.isNotBlank() }
            ?.let { return@io uploadedEntity(it, localMedia, configId) }

        // The same bytes already there, e.g. from Synology Photos' own backup?
        val sha = sha256(localMedia)
        post("/upload/check", JSONObject().put("hashes", JSONArray().put(sha)))
            .optJSONObject("have")?.optString(sha)?.takeIf { it.isNotBlank() }
            ?.let { return@io uploadedEntity(it, localMedia, configId) }

        // Thumbnails first: the server attaches them when the original lands.
        localDerivatives(localMedia)?.let { (thumb, preview) ->
            putBytes("/upload/$sha/preview", preview)
            putBytes("/upload/$sha/thumb", thumb)
        }

        val url = "$api/upload/$sha".toHttpUrl().newBuilder()
            .addQueryParameter("name", localMedia.label)
            .addQueryParameter("mtime", localMedia.timestamp.toString())
            .addQueryParameter("device", device)
            .addQueryParameter("local", local)
            .build()
        val body = object : RequestBody() {
            override fun contentType(): MediaType? = localMedia.mimeType.toMediaTypeOrNull()
            override fun writeTo(sink: BufferedSink) {
                openOriginal(localMedia.getUri()).source().use { sink.writeAll(it) }
            }
        }
        val id = client.newCall(Request.Builder().url(url).put(body).build()).execute().use { r ->
            val text = r.body.string()
            if (!r.isSuccessful) {
                val detail = runCatching { JSONObject(text).optString("detail") }.getOrNull().orEmpty()
                throw LesphotosHttpException(r.code, "upload failed $detail")
            }
            JSONObject(text).getString("id")
        }
        uploadedEntity(id, localMedia, configId)
    }

    private fun uploadedEntity(id: String, media: Media, configId: Long) = CloudMediaEntity(
        remoteId = id,
        providerType = providerType,
        serverConfigId = configId,
        label = media.label,
        mimeType = media.mimeType,
        timestamp = media.timestamp * 1000L,
        takenTimestamp = media.takenTimestamp,
        size = media.size,
        duration = media.duration,
        favorite = media.favorite != 0,
        syncState = SyncState.SYNCED,
        localCopyPath = media.getUri().toString(),
        thumbnailUrl = "$api/photos/$id/thumb",
        originalUrl = "$api/photos/$id/original",
        lastSyncedAt = media.timestamp * 1000L,
        fileId = media.id.toString()
    )

    override suspend fun bulkUploadCheck(hashes: List<String>): Result<Map<String, Boolean>> = io {
        // Only SHA-256 means anything to the server; other digests answer "not there".
        val sha = hashes.map { it.lowercase() }.filter { it.length == 64 }.distinct()
        val have = HashMap<String, String>()
        sha.chunked(1000).forEach { chunk ->
            val found = post("/upload/check", JSONObject().put("hashes", JSONArray(chunk)))
                .optJSONObject("have") ?: JSONObject()
            found.keys().forEach { h -> have[h] = found.getString(h) }
        }
        idsByHash.putAll(have)
        hashes.mapIndexed { i, h -> i.toString() to (h.lowercase() in have) }.toMap()
    }

    override fun verifiedRemoteId(contentHash: String): String? = idsByHash[contentHash.lowercase()]

    companion object {
        internal val SERVER_EXTS = setOf(
            "jpg", "jpeg", "png", "gif", "webp", "heic", "heif",
            "mp4", "mov", "m4v", "avi", "3gp", "mkv", "wmv", "mpg", "mpeg"
        )
        private val VIDEO_TYPES = mapOf(
            "mp4" to "video/mp4", "m4v" to "video/mp4", "mov" to "video/quicktime",
            "3gp" to "video/3gpp", "mkv" to "video/x-matroska", "avi" to "video/x-msvideo",
            "webm" to "video/webm", "mts" to "video/mp2t", "m2ts" to "video/mp2t"
        )
        private val IMAGE_TYPES = mapOf(
            "jpg" to "image/jpeg", "jpeg" to "image/jpeg", "heic" to "image/heic",
            "heif" to "image/heif", "png" to "image/png", "gif" to "image/gif",
            "webp" to "image/webp", "dng" to "image/x-adobe-dng", "avif" to "image/avif"
        )

        internal fun mimeTypeFor(name: String, video: Boolean): String {
            val ext = name.substringAfterLast('.', "").lowercase()
            return if (video) VIDEO_TYPES[ext] ?: "video/mp4" else IMAGE_TYPES[ext] ?: VIDEO_TYPES[ext] ?: "image/jpeg"
        }

        /** The server's "taken" is wall-clock time where the photo was taken, no zone. */
        internal fun parseLocalTime(value: String?): Long = runCatching {
            LocalDateTime.parse(value).atZone(ZoneId.systemDefault()).toInstant().toEpochMilli()
        }.getOrDefault(0L)

        /** The inverse, for asking the server about a phone photo. */
        internal fun localWallTime(epochMs: Long): String =
            LocalDateTime.ofInstant(Instant.ofEpochMilli(epochMs), ZoneId.systemDefault())
                .withNano(0).toString().let { if (it.length == 16) "$it:00" else it }

        internal fun parseDay(value: String?): Long = runCatching {
            LocalDate.parse(value).atStartOfDay(ZoneId.systemDefault()).toInstant().toEpochMilli()
        }.getOrDefault(0L)
    }
}
