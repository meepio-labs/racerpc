package com.meepio.middleware.rpc.serialize;

import com.caucho.hessian.io.Hessian2Input;
import com.caucho.hessian.io.Hessian2Output;
import com.meepio.middleware.rpc.protocol.SerializeType;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;

/**
 * Hessian2 序列化，Java 内部调用高兼容默认。
 */
public class Hessian2Serializer implements Serializer {

    @Override
    public byte[] serialize(Object obj) throws SerializeException {
        if (obj == null) {
            return new byte[0];
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        Hessian2Output h2o = new Hessian2Output(out);
        try {
            h2o.writeObject(obj);
            h2o.flush();
            return out.toByteArray();
        } catch (Exception e) {
            throw new SerializeException("hessian2 serialize failed", e);
        } finally {
            try { h2o.close(); } catch (Exception ignored) {}
        }
    }

    @SuppressWarnings("unchecked")
    @Override
    public <T> T deserialize(byte[] bytes, Class<T> clazz) throws SerializeException {
        if (bytes == null || bytes.length == 0) {
            return null;
        }
        ByteArrayInputStream in = new ByteArrayInputStream(bytes);
        Hessian2Input h2i = new Hessian2Input(in);
        try {
            return (T) h2i.readObject();
        } catch (Exception e) {
            throw new SerializeException("hessian2 deserialize failed", e);
        } finally {
            try { h2i.close(); } catch (Exception ignored) {}
        }
    }

    @Override
    public SerializeType type() {
        return SerializeType.HESSIAN2;
    }
}
