package com.meepio.middleware.rpc.example;

import com.meepio.middleware.rpc.RpcErrorCode;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * 错误码跨语言黄金清单一致性测试。
 *
 * Java RpcErrorCode enum 是四语言（Java/Go/Python/Node）错误码的权威来源。
 * 本测试锁定 enum 名称与顺序，与 docs/error-codes.md 黄金清单逐字对齐。
 * 任一端漂移会导致对应端单测失败。
 */
public class ErrorCodeConformanceTest {

    private static final List<String> GOLDEN = Arrays.asList(
            "TIMEOUT", "NO_PROVIDER", "SERIALIZE", "NETWORK",
            "LIMIT", "CIRCUIT", "BAD_REQUEST", "UNAUTHORIZED", "FORBIDDEN", "UNKNOWN");

    @Test
    public void enumNamesMatchGolden() {
        List<String> names = new ArrayList<String>();
        for (RpcErrorCode c : RpcErrorCode.values()) {
            names.add(c.name());
        }
        assertEquals("RpcErrorCode 漂移：与黄金清单不一致", GOLDEN, names);
    }

    @Test
    public void noDuplicates() {
        long distinct = Arrays.stream(RpcErrorCode.values()).map(Enum::name).distinct().count();
        assertEquals("存在重复错误码", RpcErrorCode.values().length, distinct);
    }

    @Test
    public void allGoldenCodesExist() {
        for (String g : GOLDEN) {
            assertTrue("缺少错误码 " + g, Arrays.stream(RpcErrorCode.values())
                    .anyMatch(c -> c.name().equals(g)));
        }
    }
}
