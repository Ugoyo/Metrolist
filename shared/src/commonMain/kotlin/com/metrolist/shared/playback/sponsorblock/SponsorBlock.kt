package com.metrolist.shared.playback.sponsorblock

import com.metrolist.shared.deviceconnect.DeviceCrypto
import com.metrolist.shared.model.MusicVideoType
import com.metrolist.shared.model.SongItem
import com.metrolist.shared.model.isPodcast
import com.metrolist.shared.model.parseMusicVideoType
import com.metrolist.shared.network.ExpectedHttpFailureStatusCodes
import com.metrolist.shared.network.createHttpClient
import com.metrolist.shared.network.readTextLimited
import com.metrolist.shared.settings.Settings
import io.ktor.client.HttpClient
import io.ktor.client.plugins.timeout
import io.ktor.client.request.parameter
import io.ktor.client.request.prepareGet
import io.ktor.http.HttpStatusCode
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.doubleOrNull
import kotlin.time.Duration.Companion.hours
import kotlin.time.Duration.Companion.minutes
import kotlin.time.TimeMark
import kotlin.time.TimeSource

private val podcastCategories = setOf("sponsor", "selfpromo", "interaction")

/** Categories offered for music videos, in settings order. `music_offtopic` is SponsorBlock's non-music category. */
val sponsorBlockMusicVideoCategoryOptions = listOf("music_offtopic", "sponsor", "selfpromo", "intro", "outro")
const val DEFAULT_SPONSORBLOCK_MUSIC_VIDEO_CATEGORIES = "music_offtopic"
private val requestedCategories = podcastCategories + sponsorBlockMusicVideoCategoryOptions
private const val MAX_RESPONSE_BYTES = 1024 * 1024
private const val MAX_SEGMENTS_PER_VIDEO = 1000

data class SponsorBlockSettings(
    val podcasts: Boolean,
    val musicVideoCategories: Set<String>,
) {
    val enabled: Boolean
        get() = podcasts || musicVideoCategories.isNotEmpty()

    fun categoriesFor(song: SongItem?): Set<String> {
        if (song == null || song.isLocal || song.isUploaded || song.id.startsWith("local_")) return emptySet()
        // Album tracks (ATV) and live streams are excluded: segment times only match a video's own audio.
        return when (parseMusicVideoType(song.musicVideoType)) {
            MusicVideoType.PODCAST_EPISODE -> if (podcasts) podcastCategories else emptySet()
            MusicVideoType.OMV, MusicVideoType.UGC, MusicVideoType.VIDEO -> musicVideoCategories
            else -> emptySet()
        }
    }
}

fun parseSponsorBlockMusicVideoCategories(value: String): Set<String> =
    value.split(",").map { it.trim() }.filterTo(mutableSetOf()) { it in sponsorBlockMusicVideoCategoryOptions }

val Settings.sponsorBlockSettings: SponsorBlockSettings
    get() =
        SponsorBlockSettings(
            podcasts = sponsorBlockEnabled,
            musicVideoCategories =
                if (sponsorBlockMusicVideosEnabled) {
                    parseSponsorBlockMusicVideoCategories(sponsorBlockMusicVideoCategories)
                } else {
                    emptySet()
                },
        )

/** Podcast episodes always keep the crossfade swap at the fade's end; other songs only while SponsorBlock can skip in them. */
fun SongItem?.keepsCrossfadeSwapForSponsorBlock(): Boolean =
    this != null &&
        (
            isPodcast ||
                Settings.shared.sponsorBlockSettings
                    .categoriesFor(this)
                    .isNotEmpty()
        )

internal data class SponsorBlockSegment(
    val startMs: Long,
    val endMs: Long,
)

internal data class CategorizedSponsorBlockSegment(
    val category: String,
    val segment: SponsorBlockSegment,
)

internal fun parseSponsorBlockSegments(
    body: String,
    videoId: String,
): List<CategorizedSponsorBlockSegment> {
    if (body.length > MAX_RESPONSE_BYTES) return emptyList()
    val videos = Json.parseToJsonElement(body) as? JsonArray ?: return emptyList()
    val video = videos.filterIsInstance<JsonObject>().firstOrNull { (it["videoID"] as? JsonPrimitive)?.contentOrNull == videoId }
    val segments = video?.get("segments") as? JsonArray ?: return emptyList()
    if (segments.size > MAX_SEGMENTS_PER_VIDEO) return emptyList()
    return segments
        .mapNotNull { element ->
            val segment = element as? JsonObject ?: return@mapNotNull null
            val category =
                (segment["category"] as? JsonPrimitive)?.contentOrNull?.takeIf { it in requestedCategories }
                    ?: return@mapNotNull null
            if ((segment["actionType"] as? JsonPrimitive)?.contentOrNull != "skip") return@mapNotNull null
            val range = segment["segment"] as? JsonArray ?: return@mapNotNull null
            if (range.size != 2) return@mapNotNull null
            val start = (range[0] as? JsonPrimitive)?.doubleOrNull ?: return@mapNotNull null
            val end = (range[1] as? JsonPrimitive)?.doubleOrNull ?: return@mapNotNull null
            if (!start.isFinite() || !end.isFinite() || start < 0 || end <= start || end * 1000 >= Long.MAX_VALUE.toDouble()) {
                return@mapNotNull null
            }
            SponsorBlockSegment((start * 1000).toLong(), (end * 1000).toLong())
                .takeIf { it.endMs > it.startMs }
                ?.let { CategorizedSponsorBlockSegment(category, it) }
        }
}

internal fun List<CategorizedSponsorBlockSegment>.mergedSegments(categories: Set<String>): List<SponsorBlockSegment> {
    val merged = mutableListOf<SponsorBlockSegment>()
    for (segment in filter { it.category in categories }.map { it.segment }.sortedBy { it.startMs }) {
        val previous = merged.lastOrNull()
        if (previous != null && segment.startMs <= previous.endMs) {
            merged[merged.lastIndex] = previous.copy(endMs = maxOf(previous.endMs, segment.endMs))
        } else {
            merged += segment
        }
    }
    return merged
}

internal fun List<SponsorBlockSegment>.skipTarget(
    positionMs: Long,
    durationMs: Long,
): Long? = firstOrNull { positionMs >= it.startMs && positionMs < it.endMs && (durationMs <= 0 || it.endMs <= durationMs) }?.endMs

class SponsorBlockClient internal constructor(
    private val httpClient: HttpClient,
) {
    private data class CachedSegments(
        val segments: List<CategorizedSponsorBlockSegment>,
        val fetchedAt: TimeMark,
    )

    private val cache = mutableMapOf<String, CachedSegments>()
    private val mutex = Mutex()

    internal suspend fun segments(
        song: SongItem?,
        settings: SponsorBlockSettings,
    ): List<SponsorBlockSegment> {
        val categories = settings.categoriesFor(song)
        if (categories.isEmpty()) return emptyList()
        return categorizedSegments(requireNotNull(song).id).mergedSegments(categories)
    }

    private suspend fun categorizedSegments(videoId: String): List<CategorizedSponsorBlockSegment> =
        mutex.withLock {
            cache[videoId]?.let {
                val lifetime = if (it.segments.isEmpty()) 5.minutes else 1.hours
                if (it.fetchedAt.elapsedNow() < lifetime) return@withLock it.segments
                cache.remove(videoId)
            }
            val segments =
                try {
                    val prefix =
                        DeviceCrypto.sha256(videoId.encodeToByteArray()).take(2).joinToString("") {
                            (it.toInt() and 0xff).toString(16).padStart(2, '0')
                        }
                    val response =
                        httpClient
                            .prepareGet("https://sponsor.ajay.app/api/skipSegments/$prefix") {
                                attributes.put(ExpectedHttpFailureStatusCodes, setOf(HttpStatusCode.NotFound.value))
                                requestedCategories.forEach { parameter("category", it) }
                                parameter("actionType", "skip")
                                timeout { requestTimeoutMillis = 5_000 }
                            }.readTextLimited(MAX_RESPONSE_BYTES)
                    if (response.status == HttpStatusCode.OK) {
                        response.body?.let { parseSponsorBlockSegments(it, videoId) }.orEmpty()
                    } else {
                        emptyList()
                    }
                } catch (e: CancellationException) {
                    throw e
                } catch (_: Exception) {
                    emptyList()
                }
            if (cache.size >= 64) cache.remove(cache.keys.first())
            cache[videoId] = CachedSegments(segments, TimeSource.Monotonic.markNow())
            segments
        }

    companion object {
        val shared: SponsorBlockClient by lazy { SponsorBlockClient(createHttpClient()) }
    }
}
