package com.meepio.middleware.rpc.transport.thrift;

import org.apache.thrift.TException;
import org.apache.thrift.protocol.TProtocol;

/** Thread-safe binding between IDL args/result structs and one Java business method. */
public interface ThriftMethodCodec {
    Object[] readArguments(TProtocol input) throws TException;
    void writeResult(TProtocol output, Object value) throws TException;
}
