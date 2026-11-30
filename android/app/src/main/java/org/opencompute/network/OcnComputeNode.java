package org.opencompute.network;

/** Native compute node: runs the OCN QUIC task server inside the app process. */
public class OcnComputeNode {
    static {
        System.loadLibrary("ocn_compute");
    }

    public static native String startServer(
            String identityDir, String nodeId, int port, String pairingToken);

    public static native String stopServer();
}
