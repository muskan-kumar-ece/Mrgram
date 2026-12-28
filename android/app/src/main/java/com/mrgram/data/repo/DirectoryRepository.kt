package com.mrgram.data.repo

import com.mrgram.core.crypto.CryptoManager
import com.mrgram.core.crypto.HexUtils
import com.mrgram.daemon.cloud.CloudRelayClient
import com.mrgram.daemon.cloud.DirectoryProfile
import com.mrgram.data.local.dao.ContactDao
import com.mrgram.data.local.entities.ContactEntity
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.map
import javax.inject.Inject
import javax.inject.Singleton

data class PreTripSyncSummary(
    val totalSynced: Int,
    val newlyAdded: Int,
    val syncedAtSec: Long,
)

@Singleton
class DirectoryRepository @Inject constructor(
    private val cloudRelayClient: CloudRelayClient,
    private val bridgeRepository: BridgeRepository,
    private val identityRepository: IdentityRepository,
    private val contactDao: ContactDao,
) {
    fun observeContactCount(): Flow<Int> = contactDao.observeAll().map { it.size }

    suspend fun registerMyHandle(handle: String): Result<DirectoryProfile> {
        val url = bridgeRepository.getConfig().serverUrl
        return cloudRelayClient.registerDirectory(url, handle)
    }

    suspend fun preTripOfflineSync(
        sinceSec: Long = 0L,
        limit: Int = 200,
        nowEpochSec: Long = System.currentTimeMillis() / 1000L,
    ): Result<PreTripSyncSummary> {
        val myIdentity = identityRepository.getIdentity()
            ?: return Result.failure(IllegalStateException("Create your offline identity first."))
        val mySecrets = identityRepository.getVaultSecrets()
            ?: return Result.failure(IllegalStateException("Local private keys unavailable."))

        val serverUrl = bridgeRepository.getConfig().serverUrl
        val (profiles, syncedAtSec) = cloudRelayClient.syncDirectory(serverUrl, sinceSec, limit)
            .getOrElse { return Result.failure(it) }

        return runCatching {
            val myUidBytes = HexUtils.fromHex(myIdentity.uid)
            var totalSynced = 0
            var newlyAdded = 0
            for (profile in profiles) {
                val edPub = runCatching { HexUtils.fromHex(profile.ed25519Pub) }.getOrNull() ?: continue
                val xPub = runCatching { HexUtils.fromHex(profile.x25519Pub) }.getOrNull() ?: continue
                if (edPub.size != 32 || xPub.size != 32) continue

                val expectedUid = HexUtils.toHex(CryptoManager.blake3(edPub, 16))
                val expectedToken = HexUtils.toHex(CryptoManager.deriveServerRoutingToken(edPub))
                if (!profile.uid.equals(expectedUid, ignoreCase = true) ||
                    !profile.serverRoutingToken.equals(expectedToken, ignoreCase = true)
                ) {
                    continue
                }
                if (expectedUid == myIdentity.uid) continue

                val sharedSecret = CryptoManager.deriveSharedRendezvousSecret(
                    myX25519Priv = mySecrets.x25519Priv,
                    peerX25519Pub = xPub,
                    myUid = myUidBytes,
                    peerUid = HexUtils.fromHex(expectedUid),
                )
                val existing = contactDao.getById(expectedUid)
                if (existing == null) newlyAdded++
                val cleanName = ChatRepository.sanitizeDisplayName(profile.displayName)
                    .ifEmpty { "@${profile.handle}" }
                contactDao.upsert(
                    ContactEntity(
                        userId = expectedUid,
                        displayName = cleanName,
                        handle = profile.handle,
                        ed25519Pub = profile.ed25519Pub,
                        x25519Pub = profile.x25519Pub,
                        sharedRendezvousSecret = HexUtils.toHex(sharedSecret),
                        serverRoutingToken = expectedToken,
                        verifiedViaQr = existing?.verifiedViaQr ?: false,
                        addedAt = existing?.addedAt ?: nowEpochSec,
                    )
                )
                totalSynced++
            }
            PreTripSyncSummary(totalSynced = totalSynced, newlyAdded = newlyAdded, syncedAtSec = syncedAtSec)
        }
    }

    suspend fun lookupAndAddContact(
        handle: String,
        nowEpochSec: Long = System.currentTimeMillis() / 1000L,
    ): Result<ContactEntity> {
        val myIdentity = identityRepository.getIdentity()
            ?: return Result.failure(IllegalStateException("Create your offline identity first."))
        val mySecrets = identityRepository.getVaultSecrets()
            ?: return Result.failure(IllegalStateException("Local private keys unavailable."))

        val serverUrl = bridgeRepository.getConfig().serverUrl
        val profile = cloudRelayClient.lookupDirectoryByHandle(serverUrl, handle)
            .getOrElse { return Result.failure(it) }

        return runCatching {
            val edPub = HexUtils.fromHex(profile.ed25519Pub)
            val xPub = HexUtils.fromHex(profile.x25519Pub)
            val expectedUid = HexUtils.toHex(CryptoManager.blake3(edPub, 16))
            val expectedToken = HexUtils.toHex(CryptoManager.deriveServerRoutingToken(edPub))
            require(profile.uid.equals(expectedUid, ignoreCase = true)) {
                "Server directory identity mismatch (UID)"
            }
            require(profile.serverRoutingToken.equals(expectedToken, ignoreCase = true)) {
                "Server directory token mismatch"
            }
            require(expectedUid != myIdentity.uid) { "That is your own handle." }

            val existing = contactDao.getById(expectedUid)
            val sharedSecret = CryptoManager.deriveSharedRendezvousSecret(
                myX25519Priv = mySecrets.x25519Priv,
                peerX25519Pub = xPub,
                myUid = HexUtils.fromHex(myIdentity.uid),
                peerUid = HexUtils.fromHex(expectedUid),
            )
            val cleanName = ChatRepository.sanitizeDisplayName(profile.displayName)
                .ifEmpty { "@${profile.handle}" }
            val entity = ContactEntity(
                userId = expectedUid,
                displayName = cleanName,
                handle = profile.handle,
                ed25519Pub = profile.ed25519Pub,
                x25519Pub = profile.x25519Pub,
                sharedRendezvousSecret = HexUtils.toHex(sharedSecret),
                serverRoutingToken = expectedToken,
                verifiedViaQr = existing?.verifiedViaQr ?: false,
                addedAt = existing?.addedAt ?: nowEpochSec,
            )
            contactDao.upsert(entity)
            entity
        }
    }
}
