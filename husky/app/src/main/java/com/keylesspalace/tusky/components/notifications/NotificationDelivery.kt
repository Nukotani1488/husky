package com.keylesspalace.tusky.components.notifications

import android.content.Context
import android.content.SharedPreferences
import com.keylesspalace.tusky.db.AccountEntity
import com.keylesspalace.tusky.db.AccountManager
import com.keylesspalace.tusky.network.MastodonApi
import com.keylesspalace.tusky.service.StreamingService
import com.keylesspalace.tusky.settings.PrefKeys
import io.reactivex.android.schedulers.AndroidSchedulers
import io.reactivex.schedulers.Schedulers
import org.unifiedpush.android.connector.UnifiedPush
import timber.log.Timber

class NotificationDelivery(
    private val context: Context,
    private val accountManager: AccountManager,
    private val api: MastodonApi,
    private val preferences: SharedPreferences
) {

    fun distributors(): List<String> = UnifiedPush.getDistributors(context)

    private fun activeDistributor(): String? =
        preferences.getString(PrefKeys.NOTIFICATION_METHOD, METHOD_DEFAULT)
            ?.takeIf { it in distributors() }

    fun usesUnifiedPush(): Boolean = activeDistributor() != null

    fun apply() {
        if (!NotificationHelper.areNotificationsEnabled(context, accountManager)) {
            disableUnifiedPush()
            StreamingService.stopStreaming(context)
            NotificationHelper.disablePullNotifications(context)
            return
        }

        val distributor = activeDistributor()
        if (distributor == null) {
            disableUnifiedPush()
            applyBuiltIn()
        } else {
            applyUnifiedPush(distributor)
        }
    }

    fun onAccountRemoved(account: AccountEntity) {
        if (UnifiedPush.getSavedDistributor(context) != null) {
            unregister(account)
        }
    }

    private fun applyBuiltIn() {
        if (accountManager.areNotificationsStreamingEnabled()) {
            StreamingService.startStreaming(context)
            NotificationHelper.disablePullNotifications(context)
        } else {
            StreamingService.stopStreaming(context)
            NotificationHelper.enablePullNotifications(context)
        }
    }

    private fun applyUnifiedPush(distributor: String) {
        StreamingService.stopStreaming(context)
        NotificationHelper.enablePullNotifications(context)

        val saved = UnifiedPush.getSavedDistributor(context)
        if (saved != null && saved != distributor) {
            UnifiedPush.removeDistributor(context)
        }
        UnifiedPush.saveDistributor(context, distributor)

        accountManager.getAllAccountsOrderedByActive().forEach { account ->
            if (account.notificationsEnabled) register(account) else unregister(account)
        }
    }

    private fun disableUnifiedPush() {
        if (UnifiedPush.getSavedDistributor(context) == null) return

        accountManager.getAllAccountsOrderedByActive().forEach { unsubscribe(it) }
        UnifiedPush.removeDistributor(context)
    }

    private fun register(account: AccountEntity) {
        api.appInfo("Bearer ${account.accessToken}", account.domain)
            .subscribeOn(Schedulers.io())
            .observeOn(AndroidSchedulers.mainThread())
            .subscribe({ appInfo ->
                // The method or the accounts may have changed during the request
                if (usesUnifiedPush() && account in accountManager.getAllAccountsOrderedByActive()) {
                    try {
                        UnifiedPush.register(
                            context,
                            account.id.toString(),
                            account.fullName,
                            appInfo.vapidKey
                        )
                    } catch (e: UnifiedPush.VapidNotValidException) {
                        Timber.e(e, "Invalid VAPID key for ${account.fullName}")
                    }
                }
            }, { Timber.e(it, "VAPID key fetch failed") })
    }

    private fun unregister(account: AccountEntity) {
        unsubscribe(account)
        UnifiedPush.unregister(context, account.id.toString())
    }

    private fun unsubscribe(account: AccountEntity) {
        api.unsubscribePush("Bearer ${account.accessToken}", account.domain)
            .subscribeOn(Schedulers.io())
            .subscribe({}, { Timber.w(it, "Push unsubscribe failed") })
    }

    companion object {
        const val METHOD_DEFAULT = "default"
    }
}