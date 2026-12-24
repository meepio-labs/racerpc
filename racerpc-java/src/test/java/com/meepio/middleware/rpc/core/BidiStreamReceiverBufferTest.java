package com.meepio.middleware.rpc.core;

import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.serialize.SerializeException;
import com.meepio.middleware.rpc.serialize.Serializer;
import org.junit.Test;

import java.nio.charset.StandardCharsets;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

/** bidi 接收缓存的字节预算：条数没满但字节超限时同样必须拒收。 */
public class BidiStreamReceiverBufferTest {

    private static final Serializer UTF8 = new Serializer() {
        @Override
        public byte[] serialize(Object obj) {
            return String.valueOf(obj).getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public <T> T deserialize(byte[] bytes, Class<T> clazz) {
            return clazz.cast(new String(bytes, StandardCharsets.UTF_8));
        }

        @Override
        public SerializeType type() {
            return SerializeType.JSON;
        }
    };

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    @Test(timeout = 5000)
    public void byteBudgetRejectsBeforeQueuedBodiesCanPileUp() {
        BidiStreamReceiver<String> receiver =
                new BidiStreamReceiver<String>(UTF8, String.class, 64, 10L);

        assertEquals(BidiStreamReceiver.OfferResult.ACCEPTED, receiver.offer(bytes("12345")));
        assertEquals(BidiStreamReceiver.OfferResult.ACCEPTED, receiver.offer(bytes("12345")));
        assertEquals(BidiStreamReceiver.OfferResult.BUFFER_FULL, receiver.offer(bytes("x")));

        assertEquals("12345", receiver.receive(100L));
        assertEquals("12345", receiver.receive(100L));
        // 读空后预算归还，后续帧可以继续入队。
        assertEquals(BidiStreamReceiver.OfferResult.ACCEPTED,
                receiver.offer(bytes("1234567890")));
    }

    @Test(timeout = 5000)
    public void countLimitStillAppliesBelowByteBudget() {
        BidiStreamReceiver<String> receiver =
                new BidiStreamReceiver<String>(UTF8, String.class, 1, 1024L);

        assertEquals(BidiStreamReceiver.OfferResult.ACCEPTED, receiver.offer(bytes("a")));
        assertEquals(BidiStreamReceiver.OfferResult.QUEUE_FULL, receiver.offer(bytes("b")));
    }

    @Test
    public void rejectsNonPositiveBufferBudget() {
        assertThrows(IllegalArgumentException.class,
                () -> new BidiStreamReceiver<String>(UTF8, String.class, 64, 0L));
    }
}
