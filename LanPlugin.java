package com.devmidou.homacity;

import com.getcapacitor.*;
import com.getcapacitor.annotation.CapacitorPlugin;
import java.io.*;
import java.net.*;
import java.util.*;
import java.util.concurrent.*;

@CapacitorPlugin(name = "Lan")
public class LanPlugin extends Plugin {
    private volatile ServerSocket server;
    private final List<Socket> peers = new CopyOnWriteArrayList<>();
    private final ExecutorService out = Executors.newSingleThreadExecutor();

    private void closeAll() {
        try { if (server != null) server.close(); } catch (IOException ignored) {}
        server = null;
        for (Socket s : peers) { try { s.close(); } catch (IOException ignored) {} }
        peers.clear();
    }

    private String localIp() throws SocketException {
        String other = null;
        for (NetworkInterface n : Collections.list(NetworkInterface.getNetworkInterfaces())) {
            for (InetAddress a : Collections.list(n.getInetAddresses())) {
                if (!(a instanceof Inet4Address) || !a.isSiteLocalAddress()) continue;
                String name = n.getName();
                if (name.startsWith("wlan") || name.startsWith("ap") || name.startsWith("swlan")) return a.getHostAddress();
                other = a.getHostAddress();
            }
        }
        return other;
    }

    private void write(String line, Socket except) {
        out.execute(() -> {
            for (Socket s : peers) {
                if (s == except) continue;
                try { s.getOutputStream().write((line + "\n").getBytes("UTF-8")); }
                catch (IOException e) { peers.remove(s); }
            }
        });
    }

    private void listen(Socket s) {
        new Thread(() -> {
            try (BufferedReader r = new BufferedReader(new InputStreamReader(s.getInputStream(), "UTF-8"))) {
                String line;
                while ((line = r.readLine()) != null) {
                    notifyListeners("msg", new JSObject().put("d", line));
                    if (server != null) write(line, s);
                }
            } catch (IOException ignored) {}
            peers.remove(s);
        }).start();
    }

    @PluginMethod
    public void host(PluginCall call) {
        closeAll();
        try {
            String ip = localIp();
            if (ip == null) { call.reject("no wifi"); return; }
            ServerSocket ss = new ServerSocket(8765);
            server = ss;
            new Thread(() -> {
                while (!ss.isClosed()) {
                    try {
                        Socket s = ss.accept();
                        if (peers.size() >= 5) { s.close(); continue; }
                        peers.add(s);
                        listen(s);
                    } catch (IOException ignored) {}
                }
            }).start();
            call.resolve(new JSObject().put("ip", ip));
        } catch (IOException e) { call.reject(e.getMessage()); }
    }

    @PluginMethod
    public void join(PluginCall call) {
        closeAll();
        String ip = call.getString("ip");
        new Thread(() -> {
            try {
                Socket s = new Socket();
                s.connect(new InetSocketAddress(ip, 8765), 5000);
                peers.add(s);
                listen(s);
                call.resolve();
            } catch (IOException e) { call.reject(e.getMessage()); }
        }).start();
    }

    @PluginMethod
    public void send(PluginCall call) {
        write(call.getString("d", ""), null);
        call.resolve();
    }

    @Override
    protected void handleOnDestroy() { closeAll(); }
}
