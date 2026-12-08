package de.madisonmedia.cloudless.mixtape.dev

import android.Manifest
import android.content.Intent
import android.content.pm.PackageManager
import android.os.Build
import android.os.Bundle
import androidx.activity.enableEdgeToEdge
import androidx.core.content.ContextCompat

class MainActivity : TauriActivity() {
  override fun onCreate(savedInstanceState: Bundle?) {
    enableEdgeToEdge()
    // If the service started first (media button), it holds the Android context; Tauri needs
    // to set it itself in super.onCreate.
    System.loadLibrary("mixtape_app_lib")
    nativeAppOpening()
    // Tauri sets the Android context for the Rust side here; the service relies on it.
    super.onCreate(savedInstanceState)
    val wanted = mutableListOf<String>()
    if (Build.VERSION.SDK_INT >= 33) wanted += Manifest.permission.POST_NOTIFICATIONS
    // Android 17 blocks connections into the LAN without this runtime permission.
    if (Build.VERSION.SDK_INT >= 37) wanted += "android.permission.ACCESS_LOCAL_NETWORK"
    val missing = wanted.filter {
      ContextCompat.checkSelfPermission(this, it) != PackageManager.PERMISSION_GRANTED
    }
    if (missing.isNotEmpty()) requestPermissions(missing.toTypedArray(), 1)
    startForegroundService(Intent(this, PlaybackService::class.java))
  }

  companion object {
    @JvmStatic external fun nativeAppOpening()
  }
}
