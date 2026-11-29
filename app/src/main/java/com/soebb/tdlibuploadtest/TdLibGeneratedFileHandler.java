package com.soebb.tdlibuploadtest;

import org.drinkless.tdlib.Client;
import org.drinkless.tdlib.TdApi;
import java.io.File;
import java.io.FileOutputStream;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

/** Streams HTTP media directly into the destination path requested by TDLib. */
public final class TdLibGeneratedFileHandler {
    private static final String URL_CONVERSION = "#url#";
    private static final int BUFFER_SIZE = 64 * 1024;
    private static final long PROGRESS_INTERVAL_BYTES = 1024L * 1024L;

    public interface Listener {
        void onStarted(String url, String destinationPath);
        void onProgress(String url, long downloaded, long total);
        void onStreamCompleted(String url, long bytes, long streamElapsedMs);
        void onGenerationFinishResult(String url, long finishRequestElapsedMs, boolean success, String error);
        void onError(String url, String error);
    }
    private static final class Job {
        final AtomicBoolean cancelled = new AtomicBoolean(false);
        volatile HttpURLConnection connection;
    }
    private final Client client;
    private final Listener listener;
    private final ExecutorService executor = Executors.newCachedThreadPool();
    private final ConcurrentHashMap<Long, Job> jobs = new ConcurrentHashMap<>();

    public TdLibGeneratedFileHandler(Client client, Listener listener) {
        this.client=client; this.listener=listener;
    }
    public void handleStart(TdApi.UpdateFileGenerationStart update) {
        if(update==null) return;
        if (!URL_CONVERSION.equals(update.conversion)) return;
        String url=update.originalPath; long id=update.generationId; String path=update.destinationPath;
        if(url==null || !(url.startsWith("https://")||url.startsWith("http://")) || path==null || path.isEmpty()) {
            finishError(id,url,"Invalid source URL or TDLib destination path."); return;
        }
        Job job=new Job(); Job old=jobs.put(id,job); if(old!=null) cancel(old);
        listener.onStarted(url,path);
        executor.execute(() -> stream(id,url,path,job));
    }
    public void handleStop(TdApi.UpdateFileGenerationStop update) {
        if(update==null)return; Job job=jobs.remove(update.generationId); if(job!=null)cancel(job);
    }
    private void stream(long id,String url,String path,Job job) {
        File destination=new File(path); long count=0L,total=0L; boolean done=false;
        final long streamStartedAt=System.nanoTime();
        try {
            File parent=destination.getParentFile();
            if(parent!=null&&!parent.exists()&&!parent.mkdirs())throw new IllegalStateException("Cannot create TDLib destination directory.");
            HttpURLConnection c=(HttpURLConnection)new URL(url).openConnection(); job.connection=c;
            c.setInstanceFollowRedirects(true); c.setConnectTimeout(20000); c.setReadTimeout(30000);
            c.setRequestMethod("GET");
            c.setRequestProperty("User-Agent","Mozilla/5.0 (Linux; Android 12) AppleWebKit/537.36 Chrome/131.0 Mobile Safari/537.36");
            c.setRequestProperty("Referer","https://www.instagram.com/"); c.setRequestProperty("Accept","*/*");
            int status=c.getResponseCode(); if(status<200||status>=300)throw new IllegalStateException("Media server returned HTTP "+status);
            total=Math.max(0L,c.getContentLengthLong());
            byte[] buffer=new byte[BUFFER_SIZE]; long last=0L;
            try(InputStream in=c.getInputStream();FileOutputStream out=new FileOutputStream(destination,false)){
                int n; while((n=in.read(buffer))!=-1){
                    if(job.cancelled.get()||Thread.currentThread().isInterrupted())throw new InterruptedException("TDLib cancelled file generation.");
                    out.write(buffer,0,n); count+=n;
                    if(count-last>=PROGRESS_INTERVAL_BYTES){
                        last=count; client.send(new TdApi.SetFileGenerationProgress(id,total,count),ignored->{});
                        listener.onProgress(url,count,total);
                    }
                }
                out.flush();
            }
            if(job.cancelled.get())throw new InterruptedException("TDLib cancelled file generation.");
            client.send(new TdApi.SetFileGenerationProgress(id,total>0?total:count,count),ignored->{});
            done=true;
            long streamElapsedMs=(System.nanoTime()-streamStartedAt)/1_000_000L;
            listener.onStreamCompleted(url,count,streamElapsedMs);
            final long finishRequestedAt=System.nanoTime();
            try {
                client.send(new TdApi.FinishFileGeneration(id,null),response -> {
                    long finishElapsedMs=(System.nanoTime()-finishRequestedAt)/1_000_000L;
                    if(response instanceof TdApi.Error) {
                        listener.onGenerationFinishResult(url,finishElapsedMs,false,((TdApi.Error)response).message);
                    } else if(response instanceof TdApi.Ok) {
                        listener.onGenerationFinishResult(url,finishElapsedMs,true,null);
                    } else {
                        listener.onGenerationFinishResult(url,finishElapsedMs,false,
                            "Unexpected TDLib response: "+(response==null?"null":response.getClass().getSimpleName()));
                    }
                });
            } catch(Throwable finishError) {
                String message=finishError.getMessage()==null?finishError.getClass().getSimpleName():finishError.getMessage();
                listener.onGenerationFinishResult(url,(System.nanoTime()-finishRequestedAt)/1_000_000L,false,message);
            }
        } catch(InterruptedException cancelled){Thread.currentThread().interrupt();}
        catch(Throwable error){
            if(!job.cancelled.get()){
                String message=error.getMessage()==null?error.getClass().getSimpleName():error.getMessage();
                finishError(id,url,message); listener.onError(url,message);
            }
            try{destination.delete();}catch(Throwable ignored){}
        } finally {
            if(job.connection!=null)job.connection.disconnect();
            jobs.remove(id,job);
            if(!done&&job.cancelled.get())try{destination.delete();}catch(Throwable ignored){}
        }
    }
    private void finishError(long id,String url,String message){
        try{client.send(new TdApi.FinishFileGeneration(id,new TdApi.Error(500,message)),ignored->{});}catch(Throwable ignored){}
        if(listener!=null&&url!=null)listener.onError(url,message);
    }
    private void cancel(Job job){job.cancelled.set(true);if(job.connection!=null)job.connection.disconnect();}
    public void close(){for(Job job:jobs.values())cancel(job);jobs.clear();executor.shutdownNow();}
}