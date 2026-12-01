package org.opencompute.network;

import android.app.Notification;
import android.app.NotificationChannel;
import android.app.NotificationManager;
import android.app.Service;
import android.content.Intent;
import android.os.IBinder;
import android.util.Log;
import java.io.File;
import java.io.FileOutputStream;
import java.io.FileWriter;

/** Keeps the native compute node alive when the activity is backgrounded. */
public class OcnForegroundService extends Service {
    private static final String TAG = "OCN";
    private static final String CHANNEL_ID = "ocn_node";
    private static final int NOTIFICATION_ID = 1001;
    public static final int COMPUTE_PORT = 9100;
    public static final String COMPUTE_NODE_ID = "android-node-01";
    public static final String ACTION_STOP = "org.opencompute.network.action.STOP";

    @Override
    public void onCreate() {
        super.onCreate();
        createChannel();
        startForeground(NOTIFICATION_ID, buildNotification());
        new Thread(this::startNode).start();
    }

    private void startNode() {
        try {
            File identityDir = new File(getFilesDir(), "identities");
            if (!identityDir.exists() && !identityDir.mkdirs()) {
                Log.e(TAG, "cannot create identity dir");
                return;
            }
            String token = loadOrCreateToken();
            String status = OcnComputeNode.startServer(
                    identityDir.getAbsolutePath(), COMPUTE_NODE_ID, COMPUTE_PORT, token);
            try (FileWriter writer = new FileWriter(new File(getFilesDir(), "status.json"))) {
                writer.write(status);
            }
            Log.i(TAG, "OCN_COMPUTE_STATUS " + status);
        } catch (Throwable error) {
            Log.e(TAG, "service start failed: " + error.getMessage(), error);
        }
    }

    private String loadOrCreateToken() throws Exception {
        File tokenFile = new File(getFilesDir(), "pairing_token.txt");
        if (tokenFile.isFile()) {
            byte[] existing = java.nio.file.Files.readAllBytes(tokenFile.toPath());
            return new String(existing, "UTF-8").trim();
        }
        byte[] random = new byte[32];
        new java.security.SecureRandom().nextBytes(random);
        StringBuilder builder = new StringBuilder(random.length * 2);
        for (byte value : random) {
            builder.append(String.format("%02x", value));
        }
        String token = builder.toString();
        try (FileOutputStream output = new FileOutputStream(tokenFile)) {
            output.write(token.getBytes("UTF-8"));
        }
        return token;
    }

    private void createChannel() {
        NotificationManager manager = getSystemService(NotificationManager.class);
        if (manager != null) {
            manager.createNotificationChannel(new NotificationChannel(
                    CHANNEL_ID, "OCN node", NotificationManager.IMPORTANCE_LOW));
        }
    }

    private Notification buildNotification() {
        return new Notification.Builder(this, CHANNEL_ID)
                .setContentTitle("OCN compute node")
                .setContentText("Serving tasks on port " + COMPUTE_PORT)
                .setSmallIcon(android.R.drawable.stat_sys_download_done)
                .setOngoing(true)
                .build();
    }

    @Override
    public int onStartCommand(Intent intent, int flags, int startId) {
        if (intent != null && ACTION_STOP.equals(intent.getAction())) {
            stopSelf();
            return START_NOT_STICKY;
        }
        return START_STICKY;
    }

    @Override
    public void onDestroy() {
        try {
            OcnComputeNode.stopServer();
        } catch (Throwable ignored) {
        }
        super.onDestroy();
    }

    @Override
    public IBinder onBind(Intent intent) {
        return null;
    }
}
