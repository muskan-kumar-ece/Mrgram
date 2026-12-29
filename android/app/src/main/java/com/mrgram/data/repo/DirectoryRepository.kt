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
        val cleanHandle = handle.trim().trimStart('@').lowercase()
        val myIdentity = identityRepository.getIdentity()
            ?: return Result.failure(IllegalStateException("Create your offline identity first."))
        val url = bridgeRepository.getConfig().serverUrl
        return cloudRelayClient.registerDirectory(url, cleanHandle).mapCatching { profile ->
            require(profile.uid.equals(myIdentity.uid, ignoreCase = true)) {
                "Directory server returned mismatched UID"
            }
            require(profile.handle.trim().trimStart('@').equals(cleanHandle, ignoreCase = true)) {
                "Directory server returned mismatched @handle"
            }
            identityRepository.updateHandle(cleanHandle)
            profile
        }
    }

    suspend fun preTripOfflineSync(
        sinceSec: Long? = null,
        limit: Int = 200,
        nowEpochSec: Long = System.currentTimeMillis() / 1000L,
        forceFullSync: Boolean = false,
    ): Result<PreTripSyncSummary> {
        val myIdentity = identityRepository.getIdentity()
            ?: return Result.failure(IllegalStateException("Create your offline identity first."))
        val mySecrets = identityRepository.getVaultSecrets()
            ?: return Result.failure(IllegalStateException("Local private keys unavailable."))

        val cursorManaged = (sinceSec == null)
        val config = bridgeRepository.getConfig()
        var pageSince = sinceSec ?: if (forceFullSync) 0L else config.lastDirSyncSec
        var pageAfterToken: String? = null
        val safeLimit = limit.coerceIn(1, 500)
        val maxPages = 10

        return runCatching {
            val myUidBytes = HexUtils.fromHex(myIdentity.uid)
            var totalSynced = 0
            var newlyAdded = 0
            var latestSyncedAt = 0L
            var maxUpdatedAt = pageSince

            for (page in 0 until maxPages) {
                val (profiles, syncedAtSec) = cloudRelayClient
                    .syncDirectory(config.serverUrl, pageSince, safeLimit, pageAfterToken)
                    .getOrThrow()
                latestSyncedAt = maxOf(latestSyncedAt, syncedAtSec)

                for (profile in profiles) {
                    if (profile.updatedAt > maxUpdatedAt) {
                        maxUpdatedAt = profile.updatedAt
                    }
                    val edPub = runCatching { HexUtils.fromHex(profile.ed25519Pub) }.getOrNull() ?: continue
                    val xPub = runCatching { HexUtils.fromHex(profile.x25519Pub) }.getOrNull() ?: continue
                    val sigBytes = runCatching { HexUtils.fromHex(profile.sig) }.getOrNull() ?: continue
                    if (edPub.size != 32 || xPub.size != 32 || sigBytes.size != 64) continue

                    val cleanHandle = profile.handle.trim().trimStart('@').lowercase()
                    if (cleanHandle.isEmpty()) continue

                    val expectedUid = HexUtils.toHex(CryptoManager.blake3(edPub, 16))
                    val expectedToken = HexUtils.toHex(CryptoManager.deriveServerRoutingToken(edPub))
                    if (!profile.uid.equals(expectedUid, ignoreCase = true) ||
                        !profile.serverRoutingToken.equals(expectedToken, ignoreCase = true)
                    ) {
                        continue
                    }
                    val signedPayload = CryptoManager.buildDirectoryRegisterPayload(
                        expectedToken,
                        cleanHandle,
                        HexUtils.toHex(xPub),
                    )
                    if (!CryptoManager.verifyEd25519(edPub, signedPayload, sigBytes)) {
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
                        .ifEmpty { "@$cleanHandle" }
                    contactDao.upsert(
                        ContactEntity(
                            userId = expectedUid,
                            displayName = cleanName,
                            handle = cleanHandle,
                            ed25519Pub = HexUtils.toHex(edPub),
                            x25519Pub = HexUtils.toHex(xPub),
                            sharedRendezvousSecret = HexUtils.toHex(sharedSecret),
                            serverRoutingToken = expectedToken,
                            verifiedViaQr = existing?.verifiedViaQr ?: false,
                            addedAt = existing?.addedAt ?: nowEpochSec,
                        )
                    )
                    totalSynced++
                }

                if (profiles.size < safeLimit) {
                    if (cursorManaged) {
                        val nextCursor = maxOf(maxUpdatedAt, latestSyncedAt)
                        bridgeRepository.saveDirectorySyncCursor(nextCursor)
                    }
                    break
                }

                val last = profiles.last()
                val nextSince = last.updatedAt
                val nextAfter = last.serverRoutingToken.trim().lowercase()
                if (nextSince == pageSince && nextAfter == pageAfterToken) {
                    break
                }
                pageSince = nextSince
                pageAfterToken = nextAfter
                if (page == maxPages - 1 && cursorManaged && nextSince > 0L) {
                    bridgeRepository.saveDirectorySyncCursor(nextSince)
                }
            }

            PreTripSyncSummary(totalSynced = totalSynced, newlyAdded = newlyAdded, syncedAtSec = latestSyncedAt)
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
            val sigBytes = runCatching { HexUtils.fromHex(profile.sig) }.getOrNull() ?: ByteArray(0)
            require(edPub.size == 32 && xPub.size == 32) { "Invalid directory key length" }
            require(sigBytes.size == 64) { "Directory entry missing Ed25519 key signature" }

            val cleanHandle = profile.handle.trim().trimStart('@').lowercase()
            require(cleanHandle.isNotEmpty()) { "Directory entry missing handle" }

            val expectedUid = HexUtils.toHex(CryptoManager.blake3(edPub, 16))
            val expectedToken = HexUtils.toHex(CryptoManager.deriveServerRoutingToken(edPub))
            require(profile.uid.equals(expectedUid, ignoreCase = true)) {
                "Server directory identity mismatch (UID)"
            }
            require(profile.serverRoutingToken.equals(expectedToken, ignoreCase = true)) {
                "Server directory token mismatch"
            }
            val signedPayload = CryptoManager.buildDirectoryRegisterPayload(
                expectedToken,
                cleanHandle,
                HexUtils.toHex(xPub),
            )
            require(CryptoManager.verifyEd25519(edPub, signedPayload, sigBytes)) {
                "Invalid Ed25519 signature on directory entry"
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
                .ifEmpty { "@$cleanHandle" }
            val entity = ContactEntity(
                userId = expectedUid,
                displayName = cleanName,
                handle = cleanHandle,
                ed25519Pub = HexUtils.toHex(edPub),
                x25519Pub = HexUtils.toHex(xPub),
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
