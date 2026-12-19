/*
 * SPDX-FileCopyrightText: 2026 IacobIacob01
 * SPDX-License-Identifier: Apache-2.0
 */

package com.dot.gallery.cloud.core.capabilities

/**
 * A server that can hand out many thumbnails per request. The offline download asks it
 * first and fetches whatever is still missing one by one, so an implementation may stop
 * early or skip some without harm.
 */
interface BulkThumbnailProvider {
    /**
     * Fetch thumbnails for [wanted] (remote ids) and pass each to [store] as it arrives.
     * [store] returns true once the bytes are saved. Returns how many were stored.
     */
    suspend fun fetchThumbnailsInBulk(
        wanted: Set<String>,
        store: suspend (remoteId: String, bytes: ByteArray) -> Boolean
    ): Int
}
