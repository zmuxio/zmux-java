package io.zmux;

/** Live counters published independently by the session loop. Use session stats for a consistent snapshot. */
public interface SessionMeter {
    long bytesWritten();
    long bytesRead();
    long bytesSent();
    long bytesReceived();
    long datagramsSent();
    long datagramsReceived();
}
