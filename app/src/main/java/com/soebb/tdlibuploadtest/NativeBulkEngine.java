package com.soebb.tdlibuploadtest;

import android.content.Context;
import android.database.Cursor;
import android.database.sqlite.SQLiteDatabase;
import android.database.sqlite.SQLiteStatement;
import android.util.Log;

import com.yausername.youtubedl_android.YoutubeDL;
import com.yausername.youtubedl_android.YoutubeDLException;
import com.yausername.youtubedl_android.YoutubeDLRequest;
import com.yausername.youtubedl_android.YoutubeDLResponse;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.json.JSONArray;
import org.json.JSONObject;

import kotlin.Unit;
import kotlin.jvm.functions.Function3;

/**
 * Java replacement for the former Chaquopy/Python bridge.
 * SQLite state, retries, review checkpoints and chunk signatures are kept compatible.
 * The embedded youtubedl-android library has its own bundled Python runtime; this app
 * no longer ships or invokes Chaquopy or application Python source.
 */
public final class NativeBulkEngine {
    private static final String TAG = "NativeBulkEngine";
    private static final int MAX_ATTEMPTS = 4;
    private static final Pattern URL_PATTERN = Pattern.compile(
        "https?://(?:www\\.)?(?:instagram\\.com|instagr\\.am)/[^\\s<>]+",
        Pattern.CASE_INSENSITIVE
    );
    private final File databaseDirectory;
    private final File downloadDirectory;

    public interface DownloadProgressListener {
        void onProgress(String fileName, int percent);
    }

    public NativeBulkEngine(Context context) throws Exception {
        Context app = context.getApplicationContext();
        File root = new File(app.getFilesDir(), "bulk-downloader");
        databaseDirectory = new File(root, "databases");
        downloadDirectory = new File(root, "downloads");
        if (!downloadDirectory.exists() && !downloadDirectory.mkdirs())
            throw new IOException("Cannot create download directory");
        // Do not create the SQLite directory/database until a non-empty batch is imported.
        YoutubeDL.getInstance().init(app);
    }

    private SQLiteDatabase open(String path) {
        SQLiteDatabase db = SQLiteDatabase.openOrCreateDatabase(path, null);
        db.enableWriteAheadLogging();
        db.execSQL("PRAGMA foreign_keys=ON");
        db.execSQL("CREATE TABLE IF NOT EXISTS batch_info (id INTEGER PRIMARY KEY CHECK(id=1), name TEXT NOT NULL, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)");
        db.execSQL("CREATE TABLE IF NOT EXISTS posts (url TEXT PRIMARY KEY, status TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0, last_error TEXT, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)");
        db.execSQL("CREATE TABLE IF NOT EXISTS chunks (url TEXT NOT NULL, chunk_no INTEGER NOT NULL, signature TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending', updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY(url,chunk_no), FOREIGN KEY(url) REFERENCES posts(url) ON DELETE CASCADE)");
        return db;
    }

    private static String json(Object value) {
        return value == null ? JSONObject.NULL.toString() : String.valueOf(value);
    }

    private static List<String> extractLinks(String text) {
        ArrayList<String> links = new ArrayList<>();
        HashSet<String> seen = new HashSet<>();
        Matcher matcher = URL_PATTERN.matcher(text == null ? "" : text);
        while (matcher.find()) {
            String url = matcher.group().replaceAll("[.,;\\)\\]}'\\\"]+$", "");
            if (!url.isEmpty() && seen.add(url)) links.add(url);
        }
        return links;
    }

    public String createBatch(String text, String name) throws Exception {
        List<String> links = extractLinks(text);
        JSONObject result = new JSONObject();
        if (links.isEmpty()) {
            result.put("created", false); result.put("reason", "no_links"); result.put("received", 0);
            return result.toString();
        }
        if (!databaseDirectory.exists() && !databaseDirectory.mkdirs())
            throw new IOException("Cannot create database directory");
        String stamp = new java.text.SimpleDateFormat("yyyyMMdd_HHmmss", Locale.US)
            .format(new java.util.Date());
        String displayName = name == null || name.trim().isEmpty() ? "Links batch" : name.trim();
        String filename = "batch_" + stamp + "_" + UUID.randomUUID().toString().substring(0, 8) + ".sqlite3";
        File file = new File(databaseDirectory, filename);
        SQLiteDatabase db = open(file.getAbsolutePath());
        db.beginTransaction();
        try {
            db.execSQL("INSERT INTO batch_info(id,name) VALUES(1,?)", new Object[]{displayName});
            SQLiteStatement insert = db.compileStatement("INSERT OR IGNORE INTO posts(url,status) VALUES(?,'pending')");
            for (String link : links) { insert.clearBindings(); insert.bindString(1, link); insert.executeInsert(); }
            insert.close();
            db.setTransactionSuccessful();
        } finally { db.endTransaction(); db.close(); }
        result.put("created", true); result.put("database", file.getAbsolutePath());
        result.put("filename", filename); result.put("name", displayName);
        result.put("received", links.size()); result.put("inserted", links.size());
        return result.toString();
    }

    private JSONObject getCounts(String path) throws Exception {
        JSONObject out = new JSONObject();
        SQLiteDatabase db = open(path);
        try {
            String[] statuses = {"pending", "processing", "done", "failed", "review"};
            int total = 0;
            for (String status : statuses) {
                Cursor c = db.rawQuery("SELECT COUNT(*) FROM posts WHERE status=?", new String[]{status});
                int n = c.moveToFirst() ? c.getInt(0) : 0; c.close();
                out.put(status, n); total += n;
            }
            Cursor info = db.rawQuery("SELECT name FROM batch_info WHERE id=1", null);
            String name = info.moveToFirst() ? info.getString(0) : new File(path).getName();
            info.close();
            int pending=out.getInt("pending"), processing=out.getInt("processing");
            int review=out.getInt("review"), done=out.getInt("done");
            out.put("name", name); out.put("total", total);
            out.put("processed", total > 0 && pending == 0 && processing == 0 && review == 0);
            out.put("complete", total > 0 && done == total);
        } finally { db.close(); }
        return out;
    }

    public String listBatches() throws Exception {
        JSONArray array = new JSONArray();
        File[] files = databaseDirectory.listFiles((dir, name) -> name.startsWith("batch_") && name.endsWith(".sqlite3"));
        if (files == null) return array.toString();
        List<File> ordered = new ArrayList<>(); Collections.addAll(ordered, files);
        ordered.sort((a,b) -> Long.compare(b.lastModified(), a.lastModified()));
        for (File file : ordered) {
            try {
                JSONObject item = getCounts(file.getAbsolutePath());
                item.put("path", file.getAbsolutePath()); item.put("filename", file.getName());
                array.put(item);
            } catch (Exception e) { Log.w(TAG, "Skipping unreadable batch " + file, e); }
        }
        return array.toString();
    }

    public boolean deleteBatch(String path) throws Exception {
        File file = new File(path);
        if (!file.isFile() || !getCounts(path).optBoolean("processed")) return false;
        new File(path + "-wal").delete(); new File(path + "-shm").delete();
        boolean ok = file.delete();
        return ok;
    }

    public void initialize(String path) {
        SQLiteDatabase db = open(path);
        try {
            db.execSQL("UPDATE posts SET status='pending',updated_at=CURRENT_TIMESTAMP WHERE status='processing'");
            db.execSQL("UPDATE posts SET status='pending',attempts=0,last_error=NULL,updated_at=CURRENT_TIMESTAMP WHERE status='failed'");
        } finally { db.close(); }
    }

    public String counts(String path) throws Exception { return getCounts(path).toString(); }

    public String nextPending(String path) {
        SQLiteDatabase db = open(path);
        try {
            Cursor c = db.rawQuery("SELECT url FROM posts WHERE status='pending' ORDER BY rowid LIMIT 1", null);
            String value = c.moveToFirst() ? c.getString(0) : null; c.close(); return value;
        } finally { db.close(); }
    }

    public int markProcessing(String path, String url) {
        SQLiteDatabase db = open(path);
        try {
            db.execSQL("UPDATE posts SET status='processing',attempts=attempts+1,last_error=NULL,updated_at=CURRENT_TIMESTAMP WHERE url=?", new Object[]{url});
            Cursor c=db.rawQuery("SELECT attempts FROM posts WHERE url=?",new String[]{url});
            int n=c.moveToFirst()?c.getInt(0):0; c.close(); return n;
        } finally { db.close(); }
    }

    public int attemptsFor(String path, String url) {
        SQLiteDatabase db=open(path);
        try { Cursor c=db.rawQuery("SELECT attempts FROM posts WHERE url=?",new String[]{url}); int n=c.moveToFirst()?c.getInt(0):0;c.close();return n; }
        finally { db.close(); }
    }

    public void releaseProcessing(String path, String url) {
        SQLiteDatabase db=open(path);
        try { db.execSQL("UPDATE posts SET status='pending',attempts=MAX(0,attempts-1),updated_at=CURRENT_TIMESTAMP WHERE url=? AND status='processing'",new Object[]{url}); }
        finally { db.close(); }
    }

    public String retryOrFail(String path, String url, String error) throws Exception {
        SQLiteDatabase db=open(path);
        try {
            int attempts=attemptsFor(path,url);
            String status=attempts<MAX_ATTEMPTS?"pending":"failed";
            db.execSQL("UPDATE posts SET status=?,last_error=?,updated_at=CURRENT_TIMESTAMP WHERE url=?",new Object[]{status,error==null?"":error.substring(0,Math.min(2000,error.length())),url});
            JSONObject result=new JSONObject();result.put("status",status);result.put("attempts",attempts);result.put("remaining",Math.max(0,MAX_ATTEMPTS-attempts));return result.toString();
        } finally { db.close(); }
    }

    public void markReview(String path,String url,String error) {
        SQLiteDatabase db=open(path);
        try { db.execSQL("UPDATE posts SET status='review',last_error=?,updated_at=CURRENT_TIMESTAMP WHERE url=? AND status='processing'",new Object[]{error,url}); }
        finally { db.close(); }
    }

    public String reviewPosts(String path) throws Exception {
        JSONArray array=new JSONArray();SQLiteDatabase db=open(path);
        try {
            Cursor c=db.rawQuery("SELECT url,last_error FROM posts WHERE status='review' ORDER BY rowid",null);
            while(c.moveToNext()){JSONObject o=new JSONObject();o.put("url",c.getString(0));o.put("error",c.isNull(1)?"Telegram upload result is uncertain.":c.getString(1));array.put(o);}c.close();
        } finally {db.close();}
        return array.toString();
    }

    public void resolveReview(String path,String url,boolean uploaded) {
        SQLiteDatabase db=open(path);
        try { db.execSQL(uploaded
            ? "UPDATE posts SET status='done',last_error=NULL,updated_at=CURRENT_TIMESTAMP WHERE url=? AND status='review'"
            : "UPDATE posts SET status='pending',attempts=0,last_error=NULL,updated_at=CURRENT_TIMESTAMP WHERE url=? AND status='review'",new Object[]{url}); }
        finally {db.close();}
    }

    public void markDone(String path,String url) {
        SQLiteDatabase db=open(path);
        try {db.execSQL("UPDATE posts SET status='done',last_error=NULL,updated_at=CURRENT_TIMESTAMP WHERE url=?",new Object[]{url});}
        finally {db.close();}
    }

    public void markChunkSent(String path,String url,int number,String signature) {
        SQLiteDatabase db=open(path);
        try {db.execSQL("INSERT OR REPLACE INTO chunks(url,chunk_no,signature,status,updated_at) VALUES(?,?,?,'sent',CURRENT_TIMESTAMP)",new Object[]{url,number,signature});}
        finally {db.close();}
    }

    public String sentChunks(String path,String url) throws Exception {
        JSONObject result=new JSONObject();SQLiteDatabase db=open(path);
        try {Cursor c=db.rawQuery("SELECT chunk_no,signature FROM chunks WHERE url=? AND status='sent'",new String[]{url});while(c.moveToNext())result.put(String.valueOf(c.getInt(0)),c.getString(1));c.close();}
        finally {db.close();}
        return result.toString();
    }

    private static String sha256(String value) throws Exception {
        byte[] bytes=MessageDigest.getInstance("SHA-256").digest(value.getBytes("UTF-8"));
        StringBuilder out=new StringBuilder();for(byte b:bytes)out.append(String.format(Locale.US,"%02x",b&0xff));return out.toString();
    }

    public String planChunks(String mediaJson,String sentJson) throws Exception {
        JSONArray media=new JSONArray(mediaJson);JSONObject sent=new JSONObject(sentJson==null?"{}":sentJson);JSONArray plan=new JSONArray();
        for(int start=0;start<media.length();start+=10){
            JSONArray part=new JSONArray();StringBuilder ids=new StringBuilder();
            for(int i=start;i<Math.min(start+10,media.length());i++){JSONObject item=media.getJSONObject(i);part.put(item);if(ids.length()>0)ids.append('|');ids.append(item.optString("id"));}
            int number=start/10;String signature=sha256(ids.toString());
            if(!signature.equals(sent.optString(String.valueOf(number),""))){JSONObject chunk=new JSONObject();chunk.put("number",number);chunk.put("signature",signature);chunk.put("media",part);plan.put(chunk);}
        }
        return plan.toString();
    }

    private static List<JSONObject> flatten(JSONObject info) throws Exception {
        ArrayList<JSONObject> out=new ArrayList<>();JSONArray entries=info.optJSONArray("entries");
        if(entries==null){out.add(info);return out;}
        for(int i=0;i<entries.length();i++){JSONObject e=entries.optJSONObject(i);if(e!=null)out.addAll(flatten(e));}
        return out;
    }

    private static boolean isVideo(JSONObject item) {
        String codec=item.optString("vcodec","");String ext=item.optString("ext","").toLowerCase(Locale.US);
        return (!codec.isEmpty()&&!codec.equals("none")) || ext.matches("mp4|m4v|mov|webm|mkv|avi|3gp");
    }

    private static JSONObject selectedFormat(JSONObject entry) throws Exception {
        JSONArray formats=entry.optJSONArray("formats");
        if(formats==null||formats.length()==0)return entry;
        ArrayList<JSONObject> videos=new ArrayList<>(), all=new ArrayList<>();
        for(int i=0;i<formats.length();i++){JSONObject f=formats.optJSONObject(i);if(f==null||f.optString("url").isEmpty())continue;all.add(f);if(isVideo(f))videos.add(f);}
        List<JSONObject> candidates=videos.isEmpty()?all:videos;
        if(candidates.isEmpty())return entry;
        if(videos.isEmpty())return candidates.get(candidates.size()-1);
        for(int target:new int[]{360,480,720})for(JSONObject f:candidates)if(f.optInt("height")==target)return f;
        for(int limit:new int[]{360,480,720}){JSONObject best=null;for(JSONObject f:candidates)if(f.optInt("height")>0&&f.optInt("height")<=limit&&(best==null||f.optInt("height")>best.optInt("height")))best=f;if(best!=null)return best;}
        return candidates.get(candidates.size()-1);
    }

    private static JSONArray mediaFromInfo(JSONObject info) throws Exception {
        JSONArray media=new JSONArray();
        for(JSONObject entry:flatten(info)){
            JSONObject selected=selectedFormat(entry);
            String id=entry.optString("id",selected.optString("format_id","media-"+media.length()));
            JSONObject item=new JSONObject();item.put("id",id);item.put("is_video",isVideo(selected)||isVideo(entry));
            item.put("width",selected.optInt("width",entry.optInt("width",0)));
            item.put("height",selected.optInt("height",entry.optInt("height",0)));
            item.put("duration",entry.optInt("duration",0));item.put("ext",selected.optString("ext",entry.optString("ext","")));
            media.put(item);
        }
        return media;
    }

    private static String captionFromInfo(JSONObject info) {
        String caption=info.optString("description","");
        if(caption.isEmpty()){try{for(JSONObject entry:flatten(info)){caption=entry.optString("description","");if(!caption.isEmpty())break;}}catch(Exception ignored){}}
        return caption.trim();
    }

    private JSONObject extractInfo(String url) throws Exception {
        YoutubeDLRequest request=new YoutubeDLRequest(url);
        request.addOption("-J");request.addOption("--no-warnings");
        request.addOption("--socket-timeout","30");request.addOption("--retries","2");
        // Reduce Instagram request bursts during metadata extraction to lower rate-limit risk.
        request.addOption("--sleep-requests","2");request.addOption("--extractor-retries","3");
        Function3<Float,Long,String,Unit> noProgress=(progress,eta,line)->Unit.INSTANCE;
        YoutubeDLResponse response=YoutubeDL.getInstance().execute(request, "probe-"+UUID.randomUUID().toString(), noProgress);
        return new JSONObject(response.getOut());
    }

    public String downloadPost(String url,DownloadProgressListener listener) throws Exception {
        String key=sha256(url).substring(0,16);File folder=new File(downloadDirectory,key);
        if(!folder.exists()&&!folder.mkdirs())throw new IOException("Cannot create post download directory");
        JSONObject info=extractInfo(url);
        List<JSONObject> entries=flatten(info);
        if(entries.isEmpty())throw new IOException("No Instagram media found");
        YoutubeDLRequest request=new YoutubeDLRequest(url);
        request.addOption("--no-warnings");request.addOption("--no-mtime");request.addOption("--continue");request.addOption("--newline");
        request.addOption("--retries","2");request.addOption("--fragment-retries","2");
        request.addOption("--socket-timeout","30");request.addOption("-N","4");request.addOption("--progress-delta","0.5");
        // Throttle extractor requests and add extractor-level retries for transient Instagram rate limits.
        request.addOption("--sleep-requests","2");request.addOption("--sleep-interval","3");request.addOption("--max-sleep-interval","6");
        request.addOption("--extractor-retries","3");
        // Use yt-dlp's built-in DASH/HLS downloader; no external Aria2 or FFmpeg binary is required.
        request.addOption("--downloader","dash,m3u8:native");
        request.addOption("-f","best[height=360]/best[height=480]/best[height=720]/best[height<=360]/best[height<=480]/best[height<=720]/best");
        request.addOption("-o",new File(folder,"%(id)s.%(ext)s").getAbsolutePath());
        Map<String,Integer> progressSteps=new ConcurrentHashMap<>();
        Function3<Float,Long,String,Unit> callback=(progress,eta,line)->{
            if(listener!=null&&progress!=null){
                int percent=Math.max(0,Math.min(100,progress.intValue()));
                String fileName="media";
                Matcher m=Pattern.compile("(?i)destination:\\s*(.+)$").matcher(line==null?"":line);
                if(m.find())fileName=new File(m.group(1).trim()).getName();
                int step=percent/10;
                Integer previous=progressSteps.get(fileName);
                if(previous==null||step>previous){
                    progressSteps.put(fileName,step);
                    listener.onProgress(fileName,Math.min(100,step*10));
                }
            }
            return Unit.INSTANCE;
        };
        YoutubeDL.getInstance().execute(request,"instagram-"+key,callback);
        ArrayList<File> files=new ArrayList<>();
        for(JSONObject entry:entries){
            String id=entry.optString("id","");
            File match=null;File[] candidates=folder.listFiles();
            if(candidates!=null)for(File f:candidates)if(f.isFile()&&f.getName().startsWith(id+".")&&!f.getName().endsWith(".part")){match=f;break;}
            if(match!=null)files.add(match);
        }
        if(files.isEmpty())throw new IOException("yt-dlp completed but no downloaded media files were found");
        JSONArray media=mediaFromInfo(info);
        while(media.length()>files.size())media.remove(media.length()-1);
        while(media.length()<files.size()){
            File f=files.get(media.length());JSONObject m=new JSONObject();m.put("id",f.getName());m.put("is_video",isVideoExtension(f.getName()));m.put("width",0);m.put("height",0);m.put("duration",0);m.put("ext",extension(f.getName()));media.put(m);
        }
        JSONArray paths=new JSONArray();for(File f:files)paths.put(f.getAbsolutePath());
        JSONObject result=new JSONObject();result.put("files",paths);result.put("media",media);result.put("caption",captionFromInfo(info));
        return result.toString();
    }

    private static String extension(String name){int i=name.lastIndexOf('.');return i<0?"":name.substring(i+1);}
    private static boolean isVideoExtension(String name){return extension(name).toLowerCase(Locale.US).matches("mp4|m4v|mov|webm|mkv|avi|3gp|mpeg|mpg|ts|mts|m2ts|ogv|vob|flv|wmv");}

    public void cleanup(String url) {
        try {File folder=new File(downloadDirectory,sha256(url).substring(0,16));deleteRecursively(folder);}
        catch(Exception e){Log.w(TAG,"Could not clean post downloads",e);}
    }
    private static void deleteRecursively(File file){if(file==null||!file.exists())return;if(file.isDirectory()){File[] children=file.listFiles();if(children!=null)for(File child:children)deleteRecursively(child);}file.delete();}
}
