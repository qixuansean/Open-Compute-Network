package org.opencompute.network;

import android.app.Activity;
import android.content.Context;
import android.net.wifi.WifiManager;
import android.os.Bundle;
import android.util.Log;
import android.view.WindowManager;
import android.widget.TextView;
import java.io.File;
import java.io.FileOutputStream;
import java.io.FileWriter;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.MulticastSocket;
import java.net.NetworkInterface;
import java.nio.ByteBuffer;
import java.security.SecureRandom;
import java.util.Enumeration;

public class MainActivity extends Activity {
    private static final String TAG = "OCN";
    private static final int MULTICAST_PORT = 5353;
    private static final String MULTICAST_GROUP = "224.0.0.251";
    private static final String COMPUTE_NODE_ID = "android-node-01";
    private static final int COMPUTE_PORT = 9100;

    private WifiManager.MulticastLock multicastLock;
    private volatile boolean listening = true;
    private MulticastSocket multicastSocket;

    @Override
    protected void onCreate(Bundle savedInstanceState) {
        super.onCreate(savedInstanceState);
        getWindow().addFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON);

        TextView textView = new TextView(this);
        textView.setTextSize(18);
        textView.setPadding(32, 32, 32, 32);

        try {
            initDiscovery();
            startComputeService();

            String jniResult;
            try {
                jniResult = new OcnNode().stringFromJNI();
            } catch (Throwable jniError) {
                jniResult = "unavailable (" + jniError.getClass().getSimpleName() + ")";
            }

            String storagePath = getFilesDir().getAbsolutePath();
            String computeStatus = "foreground service started (port " + COMPUTE_PORT + ")";

            String displayText = "=== OCN Android Node Native Engine ===\n\n"
                    + "JNI Result: " + jniResult + "\n"
                    + "Storage Dir: " + storagePath + "\n\n"
                    + "Compute: " + computeStatus + "\n"
                    + "Node ID: " + COMPUTE_NODE_ID + "\n"
                    + "Port: " + COMPUTE_PORT + "\n"
                    + "Wi-Fi IP: " + getWifiIpAddress() + "\n\n"
                    + "Discovery: Bidirectional mDNS active.";
            textView.setText(displayText);
            Log.i(TAG, "OCN_COMPUTE_STATUS " + computeStatus);
        } catch (Throwable e) {
            Log.e(TAG, "JNI Runtime Error: " + e.getMessage(), e);
            textView.setText("Failed to invoke OCN Core Native Method: " + e.getMessage());
        }

        setContentView(textView);
    }

    private void startComputeService() {
        android.content.Intent intent =
                new android.content.Intent(this, OcnForegroundService.class);
        if (android.os.Build.VERSION.SDK_INT >= 26) {
            startForegroundService(intent);
        } else {
            startService(intent);
        }
    }

    private String startComputeNode() throws Exception {
        File identityDir = new File(getFilesDir(), "identities");
        if (!identityDir.exists() && !identityDir.mkdirs()) {
            return "{\"ok\":false,\"error\":\"cannot create identity dir\"}";
        }
        String token = loadOrCreateToken();
        String status = OcnComputeNode.startServer(
                identityDir.getAbsolutePath(), COMPUTE_NODE_ID, COMPUTE_PORT, token);
        try (FileWriter writer = new FileWriter(new File(getFilesDir(), "status.json"))) {
            writer.write(status);
        }
        return status;
    }

    private String loadOrCreateToken() throws Exception {
        File tokenFile = new File(getFilesDir(), "pairing_token.txt");
        if (tokenFile.isFile()) {
            byte[] existing = java.nio.file.Files.readAllBytes(tokenFile.toPath());
            return new String(existing, "UTF-8").trim();
        }
        byte[] random = new byte[32];
        new SecureRandom().nextBytes(random);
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

    @Override
    protected void onDestroy() {
        super.onDestroy();
        listening = false;
        if (multicastSocket != null) {
            try {
                multicastSocket.close();
            } catch (Exception ignored) {}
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
        return "192.168.68.101"; // Fallback to detected POCO M6 wlan0 IP
    }

    private void initDiscovery() {
        WifiManager wifiManager = (WifiManager) getApplicationContext().getSystemService(Context.WIFI_SERVICE);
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

                // Find wlan0 interface and set it explicitly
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
                        // Extract JSON string from raw payload if embedded
                        int jsonStart = message.indexOf("{");
                        if (jsonStart >= 0) {
                            String jsonStr = message.substring(jsonStart);
                            Log.i(TAG, "OCN_DISCOVERY_RECEIVED\n" + jsonStr);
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
                String jsonPayload = "{\"node_id\":\"android-poco-m6\",\"node_name\":\"POCO-M6-Android-Node\",\"ip_address\":\"" + wifiIp + "\",\"listen_port\":9000,\"protocol_version\":1,\"platform_id\":\"android-arm64\"}";

                byte[] packet = buildMdnsAdvertisement(jsonPayload.getBytes("UTF-8"));

                DatagramSocket socket = new DatagramSocket();
                socket.setSoTimeout(5000);

                DatagramPacket dp = new DatagramPacket(packet, packet.length,
                        InetAddress.getByName(MULTICAST_GROUP), MULTICAST_PORT);
                
                // Periodically send 3 announcements every 5 seconds
                for (int i = 0; i < 3; i++) {
                    socket.send(dp);
                    Log.i(TAG, "OCN_DISCOVERY_SENT: mDNS advertisement sent to " + MULTICAST_GROUP + ":" + MULTICAST_PORT + " (IP: " + wifiIp + ")");
                    Thread.sleep(5000);
                }
                socket.close();
            } catch (Exception e) {
                Log.e(TAG, "Failed to send discovery advertisement: " + e.getMessage(), e);
            }
        }).start();
    }

    private byte[] buildMdnsAdvertisement(byte[] txtData) throws Exception {
        byte[] serviceName = "_ocn._udp.local.".getBytes("UTF-8");
        ByteBuffer bb = ByteBuffer.allocate(12 + serviceName.length + 10 + txtData.length);

        bb.putShort((short) 0x0100); // flags
        bb.putShort((short) 1);      // QDCOUNT = 1
        bb.putShort((short) 0);      // ANCOUNT = 0
        bb.putShort((short) 0);      // NSCOUNT = 0
        bb.putShort((short) 0);      // ARCOUNT = 0

        bb.put((byte) 4);
        bb.put("_ocn".getBytes("UTF-8"));
        bb.put((byte) 4);
        bb.put("_udp".getBytes("UTF-8"));
        bb.put((byte) 5);
        bb.put("local".getBytes("UTF-8"));
        bb.put((byte) 0);

        bb.putShort((short) 0x0010); // QTYPE = TXT
        bb.putShort((short) 0x0001); // QCLASS = IN
        bb.putInt(255);              // TTL
        bb.putShort((short) txtData.length); // RDLENGTH
        bb.put(txtData);            // RDATA

        return bb.array();
    }
}
