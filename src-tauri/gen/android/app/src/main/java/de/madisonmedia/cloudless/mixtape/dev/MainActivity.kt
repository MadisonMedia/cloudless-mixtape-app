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
    takeControl(intent)
  }

  override fun onNewIntent(intent: Intent) {
    super.onNewIntent(intent)
    setIntent(intent)
    takeControl(intent)
  }

  /** Opened from the media controls of another speaker: the card controls that one. */
  private fun takeControl(intent: Intent?) {
    val entityId = intent?.getStringExtra(PlaybackService.EXTRA_CONTROL) ?: return
    intent.removeExtra(PlaybackService.EXTRA_CONTROL)
    nativeControl(entityId)
  }

  // On every opening, not only the first: Android may have ended the service meanwhile (long
  // pause), while this activity lived on. Starting it again while it runs changes nothing.
  override fun onResume() {
    super.onResume()
    PlaybackService.note("app opened")
    startPlayback(retries = 3)
  }

  // Right in onResume Android may not count the app as visible yet and refuses; a moment later
  // it does.
  private fun startPlayback(retries: Int) {
    try {
      startForegroundService(Intent(this, PlaybackService::class.java))
    } catch (e: Exception) {
      PlaybackService.note("app: playback service not started yet: $e")
      if (retries > 0) window.decorView.postDelayed({ startPlayback(retries - 1) }, 500)
    }
  }

  companion object {
    @JvmStatic external fun nativeAppOpening()
    @JvmStatic external fun nativeControl(entityId: String)
  }
}
