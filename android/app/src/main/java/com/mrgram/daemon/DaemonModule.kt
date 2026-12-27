package com.mrgram.daemon

import com.mrgram.daemon.media.AndroidVoiceAudioEngine
import com.mrgram.daemon.media.VoiceAudioController
import com.mrgram.daemon.p2p.ChunkPipeTransport
import com.mrgram.daemon.p2p.WifiDirectTransport
import dagger.Binds
import dagger.Module
import dagger.hilt.InstallIn
import dagger.hilt.components.SingletonComponent
import javax.inject.Singleton

@Module
@InstallIn(SingletonComponent::class)
abstract class DaemonModule {
    @Binds
    @Singleton
    abstract fun bindDaemonController(impl: AndroidDaemonController): DaemonController

    @Binds
    @Singleton
    abstract fun bindChunkPipeTransport(impl: WifiDirectTransport): ChunkPipeTransport

    @Binds
    @Singleton
    abstract fun bindVoiceAudioController(impl: AndroidVoiceAudioEngine): VoiceAudioController
}
