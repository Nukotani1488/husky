package com.keylesspalace.tusky.service

import androidx.work.ExistingWorkPolicy
import androidx.work.OneTimeWorkRequest
import androidx.work.WorkManager
import com.keylesspalace.tusky.components.notifications.NotificationWorker
import com.keylesspalace.tusky.db.AccountManager
import com.keylesspalace.tusky.network.MastodonApi
import com.keylesspalace.tusky.components.notifications.NotificationDelivery
import io.reactivex.schedulers.Schedulers
import org.koin.android.ext.android.inject
import org.unifiedpush.android.connector.FailedReason
import org.unifiedpush.android.connector.PushService
import org.unifiedpush.android.connector.data.PushEndpoint
import org.unifiedpush.android.connector.data.PushMessage
import timber.log.Timber

class HuskyPushService : PushService() {
    private val api: MastodonApi by inject()
    private val accounts: AccountManager by inject()

    private val notificationDelivery: NotificationDelivery by inject()

    override fun onNewEndpoint(endpoint: PushEndpoint, instance: String) {
        if (!notificationDelivery.usesUnifiedPush()) return
        val account = find(instance) ?: return
        val keys = endpoint.pubKeySet ?: return
        // Types Pleroma accepts; Husky still filters locally
        val alerts = listOf(
            "follow", "favourite", "mention", "reblog", "poll",
            "pleroma:chat_mention", "pleroma:emoji_reaction"
        ).associate { "data[alerts][$it]" to true }

        api.subscribePush(
            "Bearer ${account.accessToken}", account.domain,
            endpoint.url, keys.pubKey, keys.auth, alerts
        )
            .subscribeOn(Schedulers.io())
            .subscribe({}, { Timber.e(it, "Push subscribe failed") })
    }

    override fun onMessage(message: PushMessage, instance: String) {
        // Payload deliberately unused
        WorkManager.getInstance(this).enqueueUniqueWork(
            "push_fetch",
            ExistingWorkPolicy.APPEND_OR_REPLACE,
            OneTimeWorkRequest.Builder(NotificationWorker::class.java).build()
        )
    }

    override fun onRegistrationFailed(reason: FailedReason, instance: String) {
        Timber.w("Push registration failed: $reason")
    }

    override fun onUnregistered(instance: String) {
        Timber.i("Push unregistered: $instance")
    }

    private fun find(instance: String) =
        accounts.getAllAccountsOrderedByActive().firstOrNull { it.id.toString() == instance }
}