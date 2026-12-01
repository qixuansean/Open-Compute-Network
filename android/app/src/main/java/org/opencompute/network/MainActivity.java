package org.opencompute.network;

import android.app.Activity;
import android.content.ClipData;
import android.content.ClipboardManager;
import android.content.Context;
import android.content.Intent;
import android.net.wifi.WifiManager;
import android.os.Bundle;
import android.os.Handler;
import android.os.Looper;
import android.util.Log;
import android.widget.Button;
import android.widget.TextView;
import java.io.File;
import java.io.FileInputStream;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.MulticastSocket;
import java.net.NetworkInterface;
import java.nio.ByteBuffer;
import java.util.Enumeration;
import org.json.JSONObject;

public class MainActivity extends Activity {
    private static final String TAG = "OCN";
    private static final int MULTICAST_PORT = 5353;
    private static final String MULTICAST_GROUP = "224.0.0.251";
    private static final String COMPUTE_NODE_ID = "android-node-01";
    private static final int COMPUTE_PORT = 9100;

    private WifiManager.MulticastLock multicastLock;
    private volatile boolean listening = true;
    private MulticastSocket multicastSocket;

    private TextView statusText;
    private TextView fingerprintText;
    private TextView tokenText;
    private final Handler handler = new Handler(Looper.getMainLooper());

    private final Runnable refresh = new Runnable() {
        @Override
        public void run() {
            updateStatus();
            handler.postDelayed(this, 2000);
        }
    };

    @Override
    protected void onCreate(Bundle savedInstanceState) {
        super.onCreate(savedInstanceState);
        setContentView(R.layout.activity_main);

        statusText = findViewById(R.id.statusText);
        fingerprintText = findViewById(R.id.fingerprintText);
        tokenText = findViewById(R.id.tokenText);

        Button start = findViewById(R.id.startButton);
        Button stop = findViewById(R.id.stopButton);
        Button copy = findViewById(R.id.copyToken);

        start.setOnClickListener(v -> {
            startComputeService();
            statusText.setText("Starting…");
            handler.postDelayed(this::updateStatus, 800);
        });
        stop.setOnClickListener(v -> {
            Intent intent = new Intent(this, OcnForegroundService.class);
            intent.setAction(OcnForegroundService.ACTION_STOP);
            startService(intent);
            statusText.setText("Stopped");
            handler.postDelayed(this::updateStatus, 800);
        });
        copy.setOnClickListener(v -> {
            ClipboardManager clipboard =
                    (ClipboardManager) getSystemService(Context.CLIPBOARD_SERVICE);
            clipboard.setPrimaryClip(
                    ClipData.newPlainText("OCN pairing token", tokenText.getText().toString()));
            statusText.setText("Token copied");
            handler.postDelayed(this::updateStatus, 1200);
        });

        initDiscovery();
        startComputeService();
        handler.post(refresh);
    }

    private void updateStatus() {
        File statusFile = new File(getFilesDir(), "status.json");
        File tokenFile = new File(getFilesDir(), "pairing_token.txt");
        try {
            if (tokenFile.isFile()) {
                tokenText.setText(readFile(tokenFile));
            }
            if (statusFile.isFile()) {
                JSONObject status = new JSONObject(readFile(statusFile));
                boolean ok = status.optBoolean("ok", false);
                statusText.setText(ok ? "Running on port " + status.optInt("port", COMPUTE_PORT)
                        : "Not running");
                if (status.has("fingerprint")) {
                    String fingerprint = status.optString("fingerprint");
                    String shortFingerprint = fingerprint.length() > 24
                            ? fingerprint.substring(0, 24) + "…" : fingerprint;
                    fingerprintText.setText("fingerprint: " + shortFingerprint);
                }
            } else {
                statusText.setText("Service starting…");
            }
        } catch (Exception error) {
            Log.w(TAG, "status refresh failed: " + error.getMessage());
        }
    }

    private static String readFile(File file) throws Exception {
        byte[] buffer = new byte[(int) file.length()];
        try (FileInputStream input = new FileInputStream(file)) {
            int offset = 0;
            while (offset < buffer.length) {
                int read = input.read(buffer, offset, buffer.length - offset);
                if (read < 0) {
                    break;
                }
                offset += read;
            }
        }
        return new String(buffer, "UTF-8").trim();
    }

    private void startComputeService() {
        Intent intent = new Intent(this, OcnForegroundService.class);
        if (android.os.Build.VERSION.SDK_INT >= 26) {
            startForegroundService(intent);
        } else {
            startService(intent);
        }
    }

    @Override
    protected void onDestroy() {
        super.onDestroy();
        handler.removeCallbacksAndMessages(null);
        listening = false;
        if (multicastSocket != null) {
            try {
                multicastSocket.close();
            } catch (Exception ignored) {
            }
        }
        if (multicastLock != null && multicastLock.isHeld()) {
            multicastLock.release();
            Log.i(TAG, "Released MulticastLock");
        }
    }

    private String getWifiIpAddress() {
        try {
            Enumeration<NetworkInterface> interfaces = NetworkInterface.getNetworkInterfaces();
            while (interfaces.hasMoreElements()) {
                NetworkInterface iface = interfaces.nextElement();
                if (iface.getName().startsWith("wlan")) {
                    Enumeration<InetAddress> addresses = iface.getInetAddresses();
                    while (addresses.hasMoreElements()) {
                        InetAddress addr = addresses.nextElement();
                        if (!addr.isLoopbackAddress() && addr instanceof java.net.Inet4Address) {
                            return addr.getHostAddress();
                        }
                    }
                }
            }
        } catch (Exception e) {
            Log.e(TAG, "Failed to get Wi-Fi IP address: " + e.getMessage());
        }
        return "192.168.68.101";
    }

    private void initDiscovery() {
        WifiManager wifiManager =
                (WifiManager) getApplicationContext().getSystemService(Context.WIFI_SERVICE);
        if (wifiManager != null && wifiManager.isWifiEnabled()) {
            multicastLock = wifiManager.createMulticastLock("ocn_multicast_lock");
            multicastLock.setReferenceCounted(true);
            multicastLock.acquire();
            Log.i(TAG, "Acquired WifiManager MulticastLock");

            startDiscoveryListener();
            infoDiscoveryAdvertisement();
        } else {
            Log.w(TAG, "Wi-Fi is not enabled; discovery skipped.");
        }
    }

    private void startDiscoveryListener() {
        new Thread(() -> {
            try {
                multicastSocket = new MulticastSocket(MULTICAST_PORT);
                InetAddress group = InetAddress.getByName(MULTICAST_GROUP);
                NetworkInterface wlanIface = NetworkInterface.getByName("wlan0");
                if (wlanIface != null) {
                    multicastSocket.setNetworkInterface(wlanIface);
                }
                multicastSocket.joinGroup(group);

                byte[] buf = new byte[4096];
                while (listening) {
                    DatagramPacket packet = new DatagramPacket(buf, buf.length);
                    multicastSocket.receive(packet);
                    String message = new String(packet.getData(), 0, packet.getLength(), "UTF-8");
                    if (message.contains("node_id")) {
                        int jsonStart = message.indexOf("{");
                        if (jsonStart >= 0) {
                            Log.i(TAG, "OCN_DISCOVERY_RECEIVED\n" + message.substring(jsonStart));
                        }
                    }
                }
            } catch (Exception e) {
                if (listening) {
                    Log.e(TAG, "Discovery listener error: " + e.getMessage(), e);
                }
            }
        }).start();
    }

    private void infoDiscoveryAdvertisement() {
        new Thread(() -> {
            try {
                String wifiIp = getWifiIpAddress();
                String jsonPayload = "{\"node_id\":\"android-poco-m6\",\"node_name\":\"POCO-M6-Android-Node\",\"ip_address\":\""
                        + wifiIp + "\",\"listen_port\":9000,\"protocol_version\":1,\"platform_id\":\"android-arm64\"}";
                byte[] packet = buildMdnsAdvertisement(jsonPayload.getBytes("UTF-8"));

                DatagramSocket socket = new DatagramSocket();
                socket.setSoTimeout(5000);
                DatagramPacket dp = new DatagramPacket(packet, packet.length,
                        InetAddress.getByName(MULTICAST_GROUP), MULTICAST_PORT);
                for (int i = 0; i < 3; i++) {
                    socket.send(dp);
                    Log.i(TAG, "OCN_DISCOVERY_SENT (IP: " + wifiIp + ")");
                    Thread.sleep(5000);
                }
                socket.close();
            } catch (Exception e) {
                Log.e(TAG, "Failed to send discovery advertisement: " + e.getMessage());
            }
        }).start();
    }

    private byte[] buildMdnsAdvertisement(byte[] txtData) throws Exception {
        byte[] serviceName = "_ocn._udp.local.".getBytes("UTF-8");
        ByteBuffer bb = ByteBuffer.allocate(12 + serviceName.length + 10 + txtData.length);
        bb.putShort((short) 0x0100);
        bb.putShort((short) 1);
        bb.putShort((short) 0);
        bb.putShort((short) 0);
        bb.putShort((short) 0);
        bb.put((byte) 4);
        bb.put("_ocn".getBytes("UTF-8"));
        bb.put((byte) 4);
        bb.put("_udp".getBytes("UTF-8"));
        bb.put((byte) 5);
        bb.put("local".getBytes("UTF-8"));
        bb.put((byte) 0);
        bb.putShort((short) 0x0010);
        bb.putShort((short) 0x0001);
        bb.putInt(255);
        bb.putShort((short) txtData.length);
        bb.put(txtData);
        return bb.array();
    }
}
