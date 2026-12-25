package com.mrgram.data.repo

import com.mrgram.core.crypto.HexUtils
import com.mrgram.core.crypto.RotatingTagGenerator
import com.mrgram.daemon.DaemonController
import com.mrgram.daemon.DirectMessageEngine
import com.mrgram.data.local.dao.LocalChannelDao
import com.mrgram.data.local.dao.MessageDao
import com.mrgram.data.local.entities.LocalChannelEntity
import com.mrgram.data.local.entities.MessageEntity
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.withContext
import javax.inject.Inject
import javax.inject.Singleton

data class ChannelListItem(
    val topic: String,
    val destTagHex: String,
    val hopRadius: Int,
    val messageCount: Int,
    val lastPreview: String?,
    val lastActivityAt: Long,
)

@Singleton
class ChannelRepository @Inject constructor(
    private val localChannelDao: LocalChannelDao,
    private val messageDao: MessageDao,
    private val directMessageEngine: DirectMessageEngine,
    private val daemonController: DaemonController,
) {
    fun observeChannelsWithStats(): Flow<List<ChannelListItem>> = combine(
        localChannelDao.observeAll(),
        messageDao.observeAllChannelDesc(),
    ) { channels, messages ->
        val grouped = messages.groupBy { it.chatId }
        channels.map { ch ->
            val chatMsgs = grouped[DirectMessageEngine.channelChatId(ch.topic)].orEmpty()
            ChannelListItem(
                topic = ch.topic,
                destTagHex = ch.destTag,
                hopRadius = ch.hopRadius,
                messageCount = chatMsgs.size,
                lastPreview = chatMsgs.firstOrNull()?.bodyOrMediaRef,
                lastActivityAt = ch.lastActivityAt,
            )
        }
    }

    suspend fun getChannel(topic: String): LocalChannelEntity? =
        localChannelDao.getByTopic(DirectMessageEngine.normalizeTopic(topic))

    suspend fun joinOrCreateChannel(
        rawTopic: String,
        hopRadius: Int = 2,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): LocalChannelEntity {
        val topic = DirectMessageEngine.normalizeTopic(rawTopic)
        require(topic.isNotEmpty()) { "Enter a valid channel name (e.g. main-stage)" }
        val tagHex = HexUtils.toHex(RotatingTagGenerator.deriveChannelTag(topic))
        val clamped = hopRadius.coerceIn(1, DirectMessageEngine.MAX_CHANNEL_HOPS)
        val existing = localChannelDao.getByTopic(topic)
        val entity = LocalChannelEntity(
            topic = topic,
            destTag = tagHex,
            hopRadius = clamped,
            joinedAt = existing?.joinedAt ?: nowSec,
            lastActivityAt = nowSec,
        )
        localChannelDao.upsert(entity)
        return entity
    }

    suspend fun leaveChannel(topic: String) {
        localChannelDao.delete(DirectMessageEngine.normalizeTopic(topic))
    }

    fun observeMessages(topic: String): Flow<List<MessageEntity>> =
        messageDao.observeForChat(DirectMessageEngine.channelChatId(DirectMessageEngine.normalizeTopic(topic)))

    suspend fun sendChannelMessage(topic: String, text: String, hopRadiusOverride: Int? = null): String {
        val normalized = DirectMessageEngine.normalizeTopic(topic)
        val channel = localChannelDao.getByTopic(normalized) ?: joinOrCreateChannel(normalized, hopRadiusOverride ?: 2)
        val radius = hopRadiusOverride ?: channel.hopRadius
        val frame = withContext(Dispatchers.Default) {
            directMessageEngine.prepareChannelText(normalized, text, radius)
        }
        daemonController.enqueueRoutedFrame(frame)
        return frame.msgId
    }
}
