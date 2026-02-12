package my_protocol;

import framework.IRDTProtocol;
import framework.Utils;

import java.util.Arrays;

public class MyProtocol extends IRDTProtocol {

    static final int HEADER_SIZE = 3;
    static final int DATASIZE    = 64;      // smaller = less likely to be dropped
    static final int WINDOW_SIZE = 5;       // small window to avoid queue overflow
    static final int TIMEOUT_MS  = 1500;

    static final int FLAG_DATA = 0x01;
    static final int FLAG_ACK  = 0x02;
    static final int FLAG_FIN  = 0x04;

    private int sendBase = 0;
    private int nextSeqNum = 0;
    private int totalPackets = 0;
    private Integer[][] sendBuffer;
    private boolean[] senderAcked;
    private int[] sendCount;        // tracks send generation per packet

    @Override
    public void sender() {
        System.out.println("Sending...");

        Integer[] fileContents = Utils.getFileContents(getFileID());
        if (fileContents == null) { System.out.println("[SND] ERROR: no file!"); return; }
        System.out.println("[SND] File size: " + fileContents.length + " bytes");

        totalPackets = (fileContents.length + DATASIZE - 1) / DATASIZE;
        if (totalPackets == 0) totalPackets = 1;

        sendBuffer  = new Integer[totalPackets][];
        senderAcked = new boolean[totalPackets];
        sendCount   = new int[totalPackets];

        for (int i = 0; i < totalPackets; i++) {
            int offset = i * DATASIZE;
            int len = Math.min(DATASIZE, fileContents.length - offset);
            sendBuffer[i] = new Integer[len];
            System.arraycopy(fileContents, offset, sendBuffer[i], 0, len);
        }
        System.out.println("[SND] Split into " + totalPackets + " packets");

        fillWindow();

        boolean stop = false;
        while (!stop) {
            Integer[] pkt = getNetworkLayer().receivePacket();
            if (pkt != null && pkt.length >= HEADER_SIZE) {
                int flags  = pkt[0] & 0xFF;
                int seqNum = ((pkt[1] & 0xFF) << 8) | (pkt[2] & 0xFF);

                if ((flags & FLAG_ACK) != 0 && seqNum >= 0 && seqNum < totalPackets) {
                    if (!senderAcked[seqNum]) {
                        senderAcked[seqNum] = true;
                        System.out.println("[SND] ACK #" + seqNum);
                    }
                    while (sendBase < totalPackets && senderAcked[sendBase]) sendBase++;
                    fillWindow();
                    if (sendBase >= totalPackets) {
                        System.out.println("[SND] All packets acknowledged!");
                        stop = true;
                    }
                }
            } else {
                try { Thread.sleep(5); } catch (InterruptedException e) { stop = true; }
            }
        }
        try { Thread.sleep(2000); } catch (InterruptedException e) { /* ok */ }
    }

    private void fillWindow() {
        int windowEnd = Math.min(sendBase + WINDOW_SIZE, totalPackets);
        while (nextSeqNum < windowEnd) {
            sendDataPacket(nextSeqNum);
            nextSeqNum++;
        }
    }

    private void sendDataPacket(int seqNum) {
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
        int gen = sendCount[seqNum];
        framework.Utils.Timeout.SetTimeout(TIMEOUT_MS, this, new int[]{seqNum, gen});
    }

    @Override
    public void TimeoutElapsed(Object tag) {
        int[] info = (int[]) tag;
        int seqNum = info[0];
        int gen = info[1];

        if (seqNum < sendBase || seqNum >= totalPackets) return;
        if (senderAcked[seqNum]) return;
        if (sendCount[seqNum] != gen) return;

        System.out.println("[SND] Re-sent #" + seqNum);
        sendDataPacket(seqNum);
    }

    @Override
    public Integer[] receiver() {
        System.out.println("Receiving...");

        Integer[] fileContents = new Integer[0];
        int expectedSeqNum = 0;
        int bufCap = 2500;
        Integer[][] recvData = new Integer[bufCap][];
        boolean[] recvPresent = new boolean[bufCap];
        boolean receivedFin = false;
        int finSeqNum = -1;

        boolean stop = false;
        while (!stop) {
            Integer[] pkt = getNetworkLayer().receivePacket();
            if (pkt != null && pkt.length >= HEADER_SIZE) {
                int flags = pkt[0] & 0xFF;
                if ((flags & FLAG_DATA) != 0) {
                    int seqNum = ((pkt[1] & 0xFF) << 8) | (pkt[2] & 0xFF);
                    int dataLen = pkt.length - HEADER_SIZE;
                    Integer[] data = new Integer[dataLen];
                    System.arraycopy(pkt, HEADER_SIZE, data, 0, dataLen);

                    if ((flags & FLAG_FIN) != 0) { receivedFin = true; finSeqNum = seqNum; }

                    if (seqNum >= expectedSeqNum && seqNum < bufCap) {
                        recvData[seqNum] = data;
                        recvPresent[seqNum] = true;
                    }

                    while (expectedSeqNum < bufCap && recvPresent[expectedSeqNum]) {
                        Integer[] chunk = recvData[expectedSeqNum];
                        recvData[expectedSeqNum] = null;
                        recvPresent[expectedSeqNum] = false;
                        int oldLen = fileContents.length;
                        fileContents = Arrays.copyOf(fileContents, oldLen + chunk.length);
                        System.arraycopy(chunk, 0, fileContents, oldLen, chunk.length);
                        expectedSeqNum++;
                    }

                    sendAck(seqNum);

                    if (receivedFin && expectedSeqNum > finSeqNum) {
                        System.out.println("[RCV] Transfer complete! " + fileContents.length + " bytes");
                        for (int i = 0; i < 5; i++) sendAck(finSeqNum);
                        stop = true;
                    }
                }
            } else {
                try { Thread.sleep(5); } catch (InterruptedException e) { stop = true; }
            }
        }
        return fileContents;
    }

    private void sendAck(int seqNum) {
        Integer[] pkt = new Integer[HEADER_SIZE];
        pkt[0] = FLAG_ACK;
        pkt[1] = (seqNum >> 8) & 0xFF;
        pkt[2] = seqNum & 0xFF;
        getNetworkLayer().sendPacket(pkt);
    }
}