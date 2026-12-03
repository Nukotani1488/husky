package com.keylesspalace.tusky.entity

import com.google.gson.annotations.SerializedName

data class AppInfo(@SerializedName("vapid_key") val vapidKey: String?)