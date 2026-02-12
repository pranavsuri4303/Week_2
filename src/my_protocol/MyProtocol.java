package my_protocol;

import framework.IRDTProtocol;
import framework.Utils;

import java.util.Arrays;

/**
 * Selective Repeat ARQ — reliable data transfer over an unreliable link.
 *
 * Architecture:
 *   - sender() runs on machine A: reads file, chops into packets, sends them,
 *     listens for ACKs, retransmits on timeout.
 *   - receiver() runs on machine B: receives data packets, buffers out-of-order
 *     ones, delivers in order, sends ACKs back.
 *
 * Packet format (3-byte header):
 *   [0] flags:  DATA=0x01, ACK=0x02, FIN=0x04
 *   [1] seqHi:  high byte of 16-bit sequence number
 *   [2] seqLo:  low byte of 16-bit sequence number
 *   [3..] payload (only in DATA packets)
 *
 * File sizes: 248, 2085, 6267, 21067, 53228, 141270 bytes
 * With DATASIZE=100: max packets = ceil(141270/100) = 1413
 */
public class MyProtocol extends IRDTProtocol {

    static final int HEADER_SIZE  = 3;
    static final int DATASIZE     = 512;     // bytes of payload per packet
    static final int WINDOW_SIZE  = 20;      // max unACKed packets in flight
    static final int TIMEOUT_MS   = 1200;    // retransmission timeout

    static final int FLAG_DATA = 0x01;
    static final int FLAG_ACK  = 0x02;
    static final int FLAG_FIN  = 0x04;       // marks the very last data packet

    // --- Sender state (only used on the sending machine) ---
    private int sendBase    = 0;    // seq# of oldest unACKed packet
    private int nextSeqNum  = 0;    // seq# of next packet to send for the first time
    private int totalPackets = 0;   // total number of data packets for the file
    private Integer[][] sendBuffer; // sendBuffer[i] = payload bytes for packet i
    private boolean[] senderAcked;  // senderAcked[i] = true if packet i was ACKed
    private long[] sendTime;        // sendTime[i] = timestamp of last send of packet i
    private int[] sendCount;
    // ========================================================================
    //  SENDER — runs on machine A
    // ========================================================================
    @Override
    public void sender() {
        System.out.println("Sending...");

        // 1. Read the entire file
        Integer[] fileContents = Utils.getFileContents(getFileID());
        if (fileContents == null) {
            System.out.println("[SND] ERROR: could not read file!");
            return;
        }
        System.out.println("[SND] File size: " + fileContents.length + " bytes");

        // 2. Split into packets
        totalPackets = (fileContents.length + DATASIZE - 1) / DATASIZE;
        if (totalPackets == 0) totalPackets = 1;

        sendBuffer  = new Integer[totalPackets][];
        senderAcked = new boolean[totalPackets];
        sendTime    = new long[totalPackets];
        sendCount   = new int[totalPackets];

        for (int i = 0; i < totalPackets; i++) {
            int offset = i * DATASIZE;
            int len = Math.min(DATASIZE, fileContents.length - offset);
            sendBuffer[i] = new Integer[len];
            System.arraycopy(fileContents, offset, sendBuffer[i], 0, len);
        }
        System.out.println("[SND] Split into " + totalPackets + " packets");

        // 3. Send initial window
        fillWindow();

        // 4. Main loop: receive ACKs, advance window, retransmit via timeouts
        boolean stop = false;
        while (!stop) {

            // Drain ALL available ACKs before sleeping
            boolean receivedSomething = true;
            while (receivedSomething) {
                Integer[] pkt = getNetworkLayer().receivePacket();
                if (pkt != null && pkt.length >= HEADER_SIZE) {
                    int flags  = pkt[0] & 0xFF;
                    int seqNum = ((pkt[1] & 0xFF) << 8) | (pkt[2] & 0xFF);

                    if ((flags & FLAG_ACK) != 0 && seqNum >= 0 && seqNum < totalPackets) {
                        if (!senderAcked[seqNum]) {
                            senderAcked[seqNum] = true;
                            System.out.println("[SND] ACK #" + seqNum);
                        }

                        // Slide window forward past all consecutive ACKed packets
                        while (sendBase < totalPackets && senderAcked[sendBase]) {
                            sendBase++;
                        }

                        // Send any new packets that now fall inside the window
                        fillWindow();

                        // Are we done?
                        if (sendBase >= totalPackets) {
                            System.out.println("[SND] All " + totalPackets + " packets acknowledged!");
                            stop = true;
                            break;
                        }
                    }
                } else {
                    receivedSomething = false;
                }
            }

            if (!stop) {
                try { Thread.sleep(5); } catch (InterruptedException e) { stop = true; }
            }
        }

        // Brief pause so the framework can wrap up
        try { Thread.sleep(2000); } catch (InterruptedException e) { /* ok */ }
    }

    /** Send all not-yet-sent packets that fall within [sendBase, sendBase+WINDOW_SIZE). */
    private void fillWindow() {
        int windowEnd = Math.min(sendBase + WINDOW_SIZE, totalPackets);
        while (nextSeqNum < windowEnd) {
            sendDataPacket(nextSeqNum, false);
            nextSeqNum++;
        }
    }

    /** Construct and transmit a single data packet. */
    private void sendDataPacket(int seqNum, boolean isRetransmit) {
        if (seqNum >= totalPackets) return;

        Integer[] payload = sendBuffer[seqNum];
        boolean isFin = (seqNum == totalPackets - 1);
        int flags = FLAG_DATA | (isFin ? FLAG_FIN : 0);

        Integer[] pkt = new Integer[HEADER_SIZE + payload.length];
        pkt[0] = flags;
        pkt[1] = (seqNum >> 8) & 0xFF;
        pkt[2] = seqNum & 0xFF;
        System.arraycopy(payload, 0, pkt, HEADER_SIZE, payload.length);

        getNetworkLayer().sendPacket(pkt);
        sendCount[seqNum]++;
        // Encode both seqNum and sendCount into the tag
        int currentCount = sendCount[seqNum];
        framework.Utils.Timeout.SetTimeout(TIMEOUT_MS, this, new int[]{seqNum, currentCount});

        System.out.println("[SND] " + (isRetransmit ? "Re-sent" : "Sent") +
                                   " #" + seqNum + "/" + (totalPackets - 1) + (isFin ? " [FIN]" : ""));
    }
    // ========================================================================
    //  TIMEOUT — fires on the sender machine when a packet might be lost
    // ========================================================================
    @Override
    public void TimeoutElapsed(Object tag) {
        int[] info = (int[]) tag;
        int seqNum = info[0];
        int countWhenSent = info[1];

        // Ignore if ACKed, outside window, or packet was re-sent since this timer was set
        if (seqNum < sendBase || seqNum >= totalPackets) return;
        if (senderAcked[seqNum]) return;
        if (sendCount[seqNum] != countWhenSent) return;  // stale timer

        sendDataPacket(seqNum, true);
    }

    // ========================================================================
    //  RECEIVER — runs on machine B
    // ========================================================================
    @Override
    public Integer[] receiver() {
        System.out.println("Receiving...");

        // We don't know the file size upfront, so we grow this as data arrives
        Integer[] fileContents = new Integer[0];

        int expectedSeqNum = 0;  // next in-order seq# we need

        // Out-of-order buffer using plain arrays.
        // Max possible packets = ceil(141270 / 100) = 1413, round up generously
        int bufCap = 1500;
        Integer[][] recvData    = new Integer[bufCap][];
        boolean[]   recvPresent = new boolean[bufCap];

        boolean receivedFin = false;
        int finSeqNum = -1;

        boolean stop = false;
        while (!stop) {
            Integer[] pkt = getNetworkLayer().receivePacket();

            if (pkt != null && pkt.length >= HEADER_SIZE) {
                int flags  = pkt[0] & 0xFF;

                if ((flags & FLAG_DATA) != 0) {
                    int seqNum = ((pkt[1] & 0xFF) << 8) | (pkt[2] & 0xFF);
                    int dataLen = pkt.length - HEADER_SIZE;

                    // Extract payload
                    Integer[] data = new Integer[dataLen];
                    System.arraycopy(pkt, HEADER_SIZE, data, 0, dataLen);

                    System.out.println("[RCV] Pkt #" + seqNum +
                                               ((flags & FLAG_FIN) != 0 ? " [FIN]" : "") +
                                               " len=" + dataLen + " (expect=" + expectedSeqNum + ")");

                    // Note if this is the last packet
                    if ((flags & FLAG_FIN) != 0) {
                        receivedFin = true;
                        finSeqNum = seqNum;
                    }

                    // Buffer if it's at or ahead of what we expect (ignore old duplicates)
                    if (seqNum >= expectedSeqNum && seqNum < bufCap) {
                        recvData[seqNum]    = data;
                        recvPresent[seqNum] = true;
                    }

                    // Deliver all consecutive in-order packets to the file
                    while (expectedSeqNum < bufCap && recvPresent[expectedSeqNum]) {
                        Integer[] chunk = recvData[expectedSeqNum];
                        recvData[expectedSeqNum]    = null;   // free memory
                        recvPresent[expectedSeqNum] = false;

                        int oldLen = fileContents.length;
                        fileContents = Arrays.copyOf(fileContents, oldLen + chunk.length);
                        System.arraycopy(chunk, 0, fileContents, oldLen, chunk.length);

                        expectedSeqNum++;
                    }

                    // Always ACK the packet we just received (selective repeat)
                    sendAck(seqNum);

//                    // Also ACK the highest in-order packet (helps if earlier ACKs were lost)
//                    if (expectedSeqNum > 0 && (expectedSeqNum - 1) != seqNum) {
//                        sendAck(expectedSeqNum - 1);
//                    }

                    // Are we done? All packets up to and including FIN have been delivered.
                    if (receivedFin && expectedSeqNum > finSeqNum) {
                        System.out.println("[RCV] Transfer complete! " + fileContents.length + " bytes");
                        // Send several ACKs for the last packet to ensure sender receives at least one
                        for (int i = 0; i < 5; i++) {
                            sendAck(finSeqNum);
                        }
                        stop = true;
                    }
                }
            } else {
                try { Thread.sleep(5); } catch (InterruptedException e) { stop = true; }
            }
        }

        return fileContents;
    }

    /** Send a bare ACK packet (no payload). */
    private void sendAck(int seqNum) {
        Integer[] pkt = new Integer[HEADER_SIZE];
        pkt[0] = FLAG_ACK;
        pkt[1] = (seqNum >> 8) & 0xFF;
        pkt[2] = seqNum & 0xFF;
        getNetworkLayer().sendPacket(pkt);
    }
}