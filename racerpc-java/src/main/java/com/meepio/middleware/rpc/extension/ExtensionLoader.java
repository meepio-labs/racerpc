package com.meepio.middleware.rpc.extension;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * SPI 扩展加载器。
 * <p>
 * 配置文件位置：META-INF/rpc/&lt;spi接口全名&gt;
 * 格式：name=实现类全名（每行一个）
 * <p>
 * Spring 场景下由 ExtensionFactory 优先返回容器内 Bean，本加载器用于非 Spring 或兜底。
 */
public class ExtensionLoader<T> {

    private static final String DIR = "META-INF/rpc/";
    private static final Map<Class<?>, ExtensionLoader<?>> LOADERS = new ConcurrentHashMap<Class<?>, ExtensionLoader<?>>();

    private final Class<T> spiType;
    private final Map<String, Class<? extends T>> cachedClasses = new HashMap<String, Class<? extends T>>();
    private final Map<String, T> cachedInstances = new ConcurrentHashMap<String, T>();
    private volatile boolean loaded = false;

    private ExtensionLoader(Class<T> spiType) {
        this.spiType = spiType;
    }

    @SuppressWarnings("unchecked")
    public static <T> ExtensionLoader<T> get(Class<T> spiType) {
        ExtensionLoader<?> loader = LOADERS.get(spiType);
        if (loader == null) {
            synchronized (LOADERS) {
                loader = LOADERS.get(spiType);
                if (loader == null) {
                    loader = new ExtensionLoader<T>(spiType);
                    LOADERS.put(spiType, loader);
                }
            }
        }
        return (ExtensionLoader<T>) loader;
    }

    public T getExtension(String name) {
        if (name == null) {
            return null;
        }
        T cached = cachedInstances.get(name);
        if (cached != null) {
            return cached;
        }
        loadExtensions();
        Class<? extends T> clazz = cachedClasses.get(name);
        if (clazz == null) {
            return null;
        }
        try {
            T instance = clazz.newInstance();
            cachedInstances.put(name, instance);
            return instance;
        } catch (Exception e) {
            throw new IllegalStateException("instantiate extension " + name + " failed", e);
        }
    }

    public List<T> getExtensions() {
        loadExtensions();
        List<T> list = new ArrayList<T>();
        for (String name : cachedClasses.keySet()) {
            T ext = getExtension(name);
            if (ext != null) {
                list.add(ext);
            }
        }
        return list;
    }

    /** 编程式注册（Spring 场景用） */
    public void register(String name, T instance) {
        cachedInstances.put(name, instance);
        cachedClasses.put(name, (Class<? extends T>) instance.getClass());
    }

    private synchronized void loadExtensions() {
        if (loaded) {
            return;
        }
        String file = DIR + spiType.getName();
        try {
            ClassLoader cl = spiType.getClassLoader();
            Enumeration<URL> urls = cl.getResources(file);
            while (urls.hasMoreElements()) {
                URL url = urls.nextElement();
                try (InputStream in = url.openStream();
                     BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = reader.readLine()) != null) {
                        line = line.trim();
                        if (line.isEmpty() || line.startsWith("#")) {
                            continue;
                        }
                        int eq = line.indexOf('=');
                        if (eq <= 0) {
                            continue;
                        }
                        String name = line.substring(0, eq).trim();
                        String className = line.substring(eq + 1).trim();
                        try {
                            Class<?> clazz = Class.forName(className, true, cl);
                            if (!spiType.isAssignableFrom(clazz)) {
                                continue;
                            }
                            cachedClasses.put(name, (Class<? extends T>) clazz);
                        } catch (ClassNotFoundException e) {
                            // 忽略未加载到的实现
                        }
                    }
                }
            }
        } catch (Exception e) {
            throw new IllegalStateException("load extensions for " + spiType.getName() + " failed", e);
        }
        loaded = true;
    }
}
