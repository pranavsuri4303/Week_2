package my_protocol;

import framework.IRDTProtocol;
import framework.Utils;

import java.util.Arrays;
import java.util.TreeMap;

/**
 * Selective Repeat ARQ protocol for reliable data transfer.
 */
public class MyProtocol extends IRDTProtocol {

    // === TUNABLE PARAMETERS ===
    static final int HEADER_SIZE = 4;      // 1 byte flags + 2 bytes seq num + 1 byte reserved
    static final int DATASIZE = 128;       // payload bytes per packet
    static final int WINDOW_SIZE = 16;     // sliding window size
    static final int TIMEOUT_MS = 2000;    // retransmission timeout

    // === FLAG BITS ===
    static final int FLAG_DATA = 0x01;
    static final int FLAG_ACK  = 0x02;
    static final int FLAG_FIN  = 0x04;

    // === SENDER STATE ===
    private int sendBase = 0;
    private int nextSeqNum = 0;
    private int totalPackets = 0;
    private Integer[][] sendBuffer;
    private boolean[] acked;

    // ========================================================================
    //  SENDER
    // ========================================================================
    @Override
    public void sender() {
        System.out.println("Sending...");

        Integer[] fileContents = Utils.getFileContents(getFileID());
        System.out.println("[SND] File size: " + fileContents.length + " bytes");

        // Split file into chunks
        totalPackets = (int) Math.ceil((double) fileContents.length / DATASIZE);
        if (totalPackets == 0) totalPackets = 1;

        sendBuffer = new Integer[totalPackets][];
        acked = new boolean[totalPackets];

        for (int i = 0; i < totalPackets; i++) {
            int offset = i * DATASIZE;
            int len = Math.min(DATASIZE, fileContents.length - offset);
            sendBuffer[i] = new Integer[len];
            System.arraycopy(fileContents, offset, sendBuffer[i], 0, len);
        }

        System.out.println("[SND] Total packets: " + totalPackets);

        // Initial burst: fill the window
        while (nextSeqNum < sendBase + WINDOW_SIZE && nextSeqNum < totalPackets) {
            sendDataPacket(nextSeqNum);
            nextSeqNum++;
        }

        // Main loop: wait for ACKs and send new packets
        boolean stop = false;
        while (!stop) {
            Integer[] packet = getNetworkLayer().receivePacket();
            if (packet != null && packet.length >= HEADER_SIZE) {
                int flags = packet[0] & 0xFF;
                if ((flags & FLAG_ACK) != 0) {
                    int ackNum = ((packet[1] & 0xFF) << 8) | (packet[2] & 0xFF);
                    System.out.println("[SND] Got ACK #" + ackNum);

                    if (ackNum >= 0 && ackNum < totalPackets) {
                        acked[ackNum] = true;
                    }

                    // Advance window
                    while (sendBase < totalPackets && acked[sendBase]) {
                        sendBase++;
                    }

                    // Send new packets within window
                    while (nextSeqNum < sendBase + WINDOW_SIZE && nextSeqNum < totalPackets) {
                        sendDataPacket(nextSeqNum);
                        nextSeqNum++;
                    }

                    if (sendBase >= totalPackets) {
                        System.out.println("[SND] All packets acknowledged!");
                        stop = true;
                    }
                }
            } else {
                try {
                    Thread.sleep(5);
                } catch (InterruptedException e) {
                    stop = true;
                }
            }
        }

        // Keep running briefly so framework can finish
        try { Thread.sleep(2000); } catch (InterruptedException e) {}
    }

    private void sendDataPacket(int seqNum) {
        boolean isFin = (seqNum == totalPackets - 1);
        int flags = FLAG_DATA | (isFin ? FLAG_FIN : 0);
        Integer[] data = sendBuffer[seqNum];

        Integer[] pkt = new Integer[HEADER_SIZE + data.length];
        pkt[0] = flags;
        pkt[1] = (seqNum >> 8) & 0xFF;
        pkt[2] = seqNum & 0xFF;
        pkt[3] = data.length & 0xFF;
        System.arraycopy(data, 0, pkt, HEADER_SIZE, data.length);

        getNetworkLayer().sendPacket(pkt);
        framework.Utils.Timeout.SetTimeout(TIMEOUT_MS, this, seqNum);
        System.out.println("[SND] Sent pkt #" + seqNum + (isFin ? " [FIN]" : "") + " len=" + data.length);
    }

    // ========================================================================
    //  TIMEOUT
    // ========================================================================
    @Override
    public void TimeoutElapsed(Object tag) {
        int seqNum = (Integer) tag;
        if (seqNum < sendBase || seqNum >= totalPackets) return;
        if (acked[seqNum]) return;

        System.out.println("[SND] Timeout, resending #" + seqNum);
        sendDataPacket(seqNum);
    }

    // ========================================================================
    //  RECEIVER
    // ========================================================================
    @Override
    public Integer[] receiver() {
        System.out.println("Receiving...");

        Integer[] fileContents = new Integer[0];
        int expectedSeqNum = 0;
        TreeMap<Integer, Integer[]> recvBuffer = new TreeMap<>();
        boolean receivedFin = false;
        int finSeqNum = -1;

        boolean stop = false;
        while (!stop) {
            Integer[] packet = getNetworkLayer().receivePacket();

            if (packet != null && packet.length >= HEADER_SIZE) {
                int flags = packet[0] & 0xFF;

                if ((flags & FLAG_DATA) != 0) {
                    int seqNum = ((packet[1] & 0xFF) << 8) | (packet[2] & 0xFF);
                    int dataLen = packet.length - HEADER_SIZE;

                    Integer[] data = new Integer[dataLen];
                    System.arraycopy(packet, HEADER_SIZE, data, 0, dataLen);

                    System.out.println("[RCV] Got pkt #" + seqNum +
                                               ((flags & FLAG_FIN) != 0 ? " [FIN]" : "") +
                                               " len=" + dataLen + " (expect #" + expectedSeqNum + ")");

                    if ((flags & FLAG_FIN) != 0) {
                        receivedFin = true;
                        finSeqNum = seqNum;
                    }

                    // Buffer if within window or expected
                    if (seqNum >= expectedSeqNum) {
                        recvBuffer.put(seqNum, data);
                    }

                    // Deliver in-order
                    while (recvBuffer.containsKey(expectedSeqNum)) {
                        Integer[] chunk = recvBuffer.remove(expectedSeqNum);
                        int oldLen = fileContents.length;
                        fileContents = Arrays.copyOf(fileContents, oldLen + chunk.length);
                        System.arraycopy(chunk, 0, fileContents, oldLen, chunk.length);
                        expectedSeqNum++;
                    }

                    // Send ACK for this packet (selective repeat)
                    sendAck(seqNum);

                    // Also ACK highest in-order if different
                    if (expectedSeqNum > 0 && expectedSeqNum - 1 != seqNum) {
                        sendAck(expectedSeqNum - 1);
                    }

                    // Done?
                    if (receivedFin && expectedSeqNum > finSeqNum) {
                        System.out.println("[RCV] Transfer complete! " + fileContents.length + " bytes");
                        stop = true;
                    }
                }
            } else {
                try {
                    Thread.sleep(5);
                } catch (InterruptedException e) {
                    stop = true;
                }
            }
        }

        return fileContents;
    }

    private void sendAck(int seqNum) {
        Integer[] pkt = new Integer[HEADER_SIZE];
        pkt[0] = FLAG_ACK;
        pkt[1] = (seqNum >> 8) & 0xFF;
        pkt[2] = seqNum & 0xFF;
        pkt[3] = 0;
        getNetworkLayer().sendPacket(pkt);
    }
}