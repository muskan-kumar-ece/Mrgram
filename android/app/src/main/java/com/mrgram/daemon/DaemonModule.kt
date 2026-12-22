package com.mrgram.daemon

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
}
