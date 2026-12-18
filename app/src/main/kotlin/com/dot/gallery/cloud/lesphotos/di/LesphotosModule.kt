/*
 * SPDX-FileCopyrightText: 2026 lesphotos fork
 * SPDX-License-Identifier: Apache-2.0
 */

package com.dot.gallery.cloud.lesphotos.di

import android.content.Context
import com.dot.gallery.cloud.core.MediaCapabilityProvider
import com.dot.gallery.cloud.core.ProviderInstanceFactory
import com.dot.gallery.cloud.core.ProviderType
import com.dot.gallery.cloud.data.dao.CloudMediaDao
import com.dot.gallery.cloud.lesphotos.LesphotosProvider
import dagger.Module
import dagger.Provides
import dagger.hilt.InstallIn
import dagger.hilt.android.qualifiers.ApplicationContext
import dagger.hilt.components.SingletonComponent
import dagger.multibindings.IntoSet
import javax.inject.Singleton

@Module
@InstallIn(SingletonComponent::class)
object LesphotosModule {

    // One provider per account, each with its own token and server address.
    @Provides
    @Singleton
    @IntoSet
    fun provideLesphotosProviderFactory(
        @ApplicationContext context: Context,
        cloudMediaDao: CloudMediaDao
    ): ProviderInstanceFactory = object : ProviderInstanceFactory {
        override val providerType = ProviderType.LESPHOTOS
        override fun create(): MediaCapabilityProvider = LesphotosProvider(context, cloudMediaDao)
    }
}
