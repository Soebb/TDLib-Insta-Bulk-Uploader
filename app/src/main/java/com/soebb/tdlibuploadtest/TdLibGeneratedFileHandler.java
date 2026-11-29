package com.soebb.tdlibuploadtest;

import org.drinkless.tdlib.Client;
import org.drinkless.tdlib.TdApi;

import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.util.Arrays;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Downloads media in bounded chunks and feeds each chunk to TDLib immediately.
 *
 * TDLib receives partial-generation progress after every written chunk. Its
 * FileManager can then upload the available local prefix while later chunks
 * are still being downloaded.
 */
public final class TdLibGeneratedFileHandler {
    private static final String URL_CONVERSION = "#url#";
    // One bounded chunk is in flight at a time. This also applies backpressure
    // when TDLib's local write path is slower than the source HTTP connection.
    private static final int BUFFER_SIZE = 512 * 1024;

    public interface Listener {
        void onStarted(String url, String destinationPath);
        void onProgress(String url, long downloaded, long total);
        void onStreamCompleted(String url, long bytes, long streamElapsedMs);
        void onGenerationFinishResult(String url, long finishRequestElapsedMs, boolean success, String error);
        void onError(String url, String error);
    }

    private static final class Job {
        final AtomicBoolean cancelled = new AtomicBoolean(false);
        final AtomicBoolean terminal = new AtomicBoolean(false);
        volatile HttpURLConnection connection;
        volatile InputStream inputStream;
        volatile long lastProgressCallbackAtMs = 0L;
        volatile int lastProgressCallbackPercent = -1;
    }

    private final Client client;
    private final Listener listener;
    private final ExecutorService executor = Executors.newCachedThreadPool();
    private final ConcurrentHashMap<Long, Job> jobs = new ConcurrentHashMap<>();

    public TdLibGeneratedFileHandler(Client client, Listener listener) {
        this.client = client;
        this.listener = listener;
    }

    public void handleStart(TdApi.UpdateFileGenerationStart update) {
        if (update == null || !URL_CONVERSION.equals(update.conversion)) return;

        String url = update.originalPath;
        long id = update.generationId;
        if (url == null || !(url.startsWith("https://") || url.startsWith("http://"))) {
            finishError(id, url, "Invalid source URL.");
            return;
        }

        Job job = new Job();
        Job old = jobs.put(id, job);
        if (old != null) cancel(old);

        if (listener != null) listener.onStarted(url, update.destinationPath);
        executor.execute(() -> openSource(id, url, job));
    }

    public void handleStop(TdApi.UpdateFileGenerationStop update) {
        if (update == null) return;
        Job job = jobs.remove(update.generationId);
        if (job != null) cancel(job);
    }

    private void openSource(long id, String url, Job job) {
        final long startedAt = System.nanoTime();
        try {
            if (job.cancelled.get()) return;

            HttpURLConnection connection = (HttpURLConnection) new URL(url).openConnection();
            job.connection = connection;
            connection.setInstanceFollowRedirects(true);
            connection.setConnectTimeout(20000);
            connection.setReadTimeout(30000);
            connection.setRequestMethod("GET");
            connection.setRequestProperty("User-Agent",
                "Mozilla/5.0 (Linux; Android 12) AppleWebKit/537.36 Chrome/131.0 Mobile Safari/537.36");
            connection.setRequestProperty("Referer", "https://www.instagram.com/");
            connection.setRequestProperty("Accept", "*/*");

            int status = connection.getResponseCode();
            if (status < 200 || status >= 300) {
                throw new IllegalStateException("Media server returned HTTP " + status);
            }

            long total = Math.max(0L, connection.getContentLengthLong());
            InputStream input = connection.getInputStream();
            job.inputStream = input;
            if (job.cancelled.get()) return;

            readAndForwardNext(id, url, job, input, total, 0L, startedAt);
        } catch (Throwable error) {
            if (!job.cancelled.get()) failJob(id, url, job, errorMessage(error));
        }
    }

    /**
     * Reads one source chunk, waits for TDLib to persist it, publishes the new
     * contiguous prefix, and only then schedules the next source read.
     */
    private void readAndForwardNext(long id, String url, Job job, InputStream input,
                                    long total, long offset, long startedAt) {
        if (job.cancelled.get() || job.terminal.get()) return;

        final byte[] chunk;
        try {
            byte[] buffer = new byte[BUFFER_SIZE];
            int count = input.read(buffer);
            if (count == -1) {
                finishStream(id, url, job, total, offset, startedAt);
                return;
            }
            if (count == 0) {
                executor.execute(() -> readAndForwardNext(id, url, job, input, total, offset, startedAt));
                return;
            }
            chunk = Arrays.copyOf(buffer, count);
        } catch (Throwable error) {
            if (!job.cancelled.get()) failJob(id, url, job, errorMessage(error));
            return;
        }

        final long nextOffset = offset + chunk.length;
        try {
            client.send(new TdApi.WriteGeneratedFilePart(id, offset, chunk), response -> {
                if (job.cancelled.get() || job.terminal.get()) return;
                if (!(response instanceof TdApi.Ok)) {
                    failJob(id, url, job, responseError("TDLib could not write generated chunk", response));
                    return;
                }

                // This update is what exposes the newly written prefix to
                // TDLib's upload manager while generation is still in progress.
                client.send(new TdApi.SetFileGenerationProgress(id, total, nextOffset), progressResponse -> {
                    if (job.cancelled.get() || job.terminal.get()) return;
                    if (!(progressResponse instanceof TdApi.Ok)) {
                        failJob(id, url, job,
                            responseError("TDLib rejected generated-file progress", progressResponse));
                        return;
                    }

                    if (listener != null && shouldReportProgress(job, nextOffset, total)) {
                        listener.onProgress(url, nextOffset, total);
                    }
                    executor.execute(() ->
                        readAndForwardNext(id, url, job, input, total, nextOffset, startedAt));
                });
            });
        } catch (Throwable error) {
            if (!job.cancelled.get()) failJob(id, url, job, errorMessage(error));
        }
    }

    private boolean shouldReportProgress(Job job, long downloaded, long total) {
        if (total <= 0L) return false;
        int percent = (int) Math.min(100L, downloaded * 100L / total);
        long now = android.os.SystemClock.elapsedRealtime();
        int previousPercent = job.lastProgressCallbackPercent;
        long previousTime = job.lastProgressCallbackAtMs;
        // Keep UI/log callbacks bounded: at most one update per 10% plus the final 100%.
        if (percent >= 100 || previousPercent < 0 || percent / 10 > previousPercent / 10) {
            job.lastProgressCallbackPercent = percent;
            job.lastProgressCallbackAtMs = now;
            return true;
        }
        return false;
    }

    private void finishStream(long id, String url, Job job, long total, long bytes, long startedAt) {
        if (job.cancelled.get() || !job.terminal.compareAndSet(false, true)) return;

        closeInput(job);
        if (job.connection != null) job.connection.disconnect();

        // Finalize the exact size, especially when the HTTP response didn't
        // provide Content-Length and TDLib had been tracking an unknown size.
        final long finishRequestedAt = System.nanoTime();
        try {
            client.send(new TdApi.SetFileGenerationProgress(id, total > 0 ? total : bytes, bytes), progressResponse -> {
                if (job.cancelled.get()) return;
                if (!(progressResponse instanceof TdApi.Ok)) {
                    String message = responseError("TDLib rejected final generated-file progress", progressResponse);
                    try {
                        client.send(new TdApi.FinishFileGeneration(id, new TdApi.Error(500, message)),
                            ignored -> completeFinishCallback(id, url, job, finishRequestedAt, false, message));
                    } catch (Throwable error) {
                        completeFinishCallback(id, url, job, finishRequestedAt, false, message + "; " + errorMessage(error));
                    }
                    return;
                }

                long streamElapsedMs = (System.nanoTime() - startedAt) / 1_000_000L;
                if (listener != null) listener.onStreamCompleted(url, bytes, streamElapsedMs);

                try {
                    client.send(new TdApi.FinishFileGeneration(id, null), response -> {
                        if (job.cancelled.get()) return;
                        if (response instanceof TdApi.Ok) {
                            completeFinishCallback(id, url, job, finishRequestedAt, true, null);
                        } else {
                            completeFinishCallback(id, url, job, finishRequestedAt, false,
                                responseError("TDLib failed to finish generated file", response));
                        }
                    });
                } catch (Throwable error) {
                    completeFinishCallback(id, url, job, finishRequestedAt, false, errorMessage(error));
                }
            });
        } catch (Throwable error) {
            String message = errorMessage(error);
            try {
                client.send(new TdApi.FinishFileGeneration(id, new TdApi.Error(500, message)),
                    ignored -> completeFinishCallback(id, url, job, finishRequestedAt, false, message));
            } catch (Throwable finishError) {
                completeFinishCallback(id, url, job, finishRequestedAt, false, message + "; " + errorMessage(finishError));
            }
        }
    }

    private void completeFinishCallback(long id, String url, Job job, long requestedAt,
                                        boolean success, String error) {
        long elapsedMs = (System.nanoTime() - requestedAt) / 1_000_000L;
        jobs.remove(id, job);
        if (listener != null) listener.onGenerationFinishResult(url, elapsedMs, success, error);
    }

    private void failJob(long id, String url, Job job, String message) {
        if (job.cancelled.get() || !job.terminal.compareAndSet(false, true)) return;
        closeInput(job);
        if (job.connection != null) job.connection.disconnect();
        jobs.remove(id, job);
        finishError(id, url, message);
    }

    private void finishError(long id, String url, String message) {
        try {
            client.send(new TdApi.FinishFileGeneration(id, new TdApi.Error(500, message)), ignored -> {});
        } catch (Throwable ignored) {
        }
        if (listener != null && url != null) listener.onError(url, message);
    }

    private String responseError(String prefix, TdApi.Object response) {
        if (response instanceof TdApi.Error) {
            return prefix + ": " + ((TdApi.Error) response).message;
        }
        return prefix + ": unexpected TDLib response " +
            (response == null ? "null" : response.getClass().getSimpleName());
    }

    private String errorMessage(Throwable error) {
        return error.getMessage() == null ? error.getClass().getSimpleName() : error.getMessage();
    }

    private void closeInput(Job job) {
        InputStream input = job.inputStream;
        job.inputStream = null;
        if (input != null) {
            try { input.close(); } catch (Throwable ignored) {}
        }
    }

    private void cancel(Job job) {
        job.cancelled.set(true);
        closeInput(job);
        if (job.connection != null) job.connection.disconnect();
    }

    public void close() {
        for (Job job : jobs.values()) cancel(job);
        jobs.clear();
        executor.shutdownNow();
    }
}
