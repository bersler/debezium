/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.olr.client;

import java.io.IOException;
import java.time.Instant;
import java.util.List;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.deser.std.StdDeserializer;

import io.debezium.connector.oracle.Scn;

/**
 * A logical streaming event.
 *
 * OpenLogReplicator emits an event that contains zero or many payload events. A payload event
 * describes a particular operation in the transaction logs. A streaming event emits zero or
 * many payloads because OpenLogReplicator supports emitting a transaction as one or multiple
 * events. By default, Debezium consumes a transaction across multiple events.
 *
 * @author Chris Cranford
 */
public class StreamingEvent {

    @JsonProperty("scn")
    @JsonDeserialize(using = ScnDeserializer.class)
    private Scn scn;
    @JsonProperty("b_scn")
    @JsonDeserialize(using = ScnDeserializer.class)
    private Scn startScn;
    @JsonProperty("e_scn")
    @JsonDeserialize(using = ScnDeserializer.class)
    private Scn commitScn;
    @JsonProperty("tm")
    @JsonDeserialize(using = TimestampAsInstantDeserializer.class)
    private Instant timestamp;
    @JsonProperty("b_tm")
    @JsonDeserialize(using = TimestampAsInstantDeserializer.class)
    private Instant startTime;
    @JsonProperty("e_tm")
    @JsonDeserialize(using = TimestampAsInstantDeserializer.class)
    private Instant commitTime;
    private String xid;
    @JsonProperty("db")
    private String databaseName;
    @JsonProperty("rsid")
    private String rsId;
    @JsonProperty("rth")
    private Integer redoThread;
    @JsonProperty("usr")
    private String userName;
    @JsonProperty("c_scn")
    @JsonDeserialize(using = ScnDeserializer.class)
    private Scn checkpointScn;
    @JsonProperty("c_idx")
    private Long checkpointIndex;
    private List<PayloadEvent> payload;

    public Scn getScn() {
        return scn;
    }

    public Scn getStartScn() {
        return startScn;
    }

    public Scn getCommitScn() {
        return commitScn;
    }

    public Instant getTimestamp() {
        return timestamp;
    }

    public Instant getStartTime() {
        return startTime;
    }

    public Instant getCommitTime() {
        return commitTime;
    }

    public String getXid() {
        return xid;
    }

    public String getDatabaseName() {
        return databaseName;
    }

    public Integer getRedoThread() {
        return redoThread;
    }

    public String getRsId() {
        return rsId;
    }
    public String getUserName() {
        return userName;
    }

    public Scn getCheckpointScn() {
        return checkpointScn;
    }

    public Long getCheckpointIndex() {
        return checkpointIndex;
    }

    public List<PayloadEvent> getPayload() {
        return payload;
    }

    @Override
    public String toString() {
        return "StreamingEvent{" +
                "scn='" + scn + '\'' +
                ", timestamp='" + timestamp + '\'' +
                ", startTime='" + startTime + '\'' +
                ", startScn='" + startScn + '\'' +
                ", commitTime='" + commitTime + '\'' +
                ", commitScn='" + commitScn + '\'' +
                ", rs_id='" + rsId + '\'' +
                ", xid='" + xid + '\'' +
                ", databaseName='" + databaseName + '\'' +
                ", userName:'" + userName + '\'' +
                ", redoThread:'" + redoThread + '\'' +
                ", checkpointScn='" + checkpointScn + '\'' +
                ", checkpointIndex=" + checkpointIndex +
                ", payload=" + payload +
                '}';
    }

    static class ScnDeserializer extends StdDeserializer<Scn> {
        ScnDeserializer() {
            super(Scn.class);
        }

        @Override
        public Scn deserialize(JsonParser jsonParser, DeserializationContext deserializationContext)
                throws IOException {
            final String scn = jsonParser.getText();
            try {
                return scn == null ? Scn.NULL : Scn.valueOf(scn);
            }
            catch (Exception e) {
                throw new IOException("Failed to deserialize SCN: " + scn);
            }
        }
    }

    static class TimestampAsInstantDeserializer extends StdDeserializer<Instant> {
        TimestampAsInstantDeserializer() {
            super(Instant.class);
        }

        @Override
        public Instant deserialize(JsonParser jsonParser, DeserializationContext deserializationContext)
                throws IOException {
            final String timestamp = jsonParser.getText();
            try {
                return Instant.ofEpochMilli(Long.parseLong(timestamp));
            }
            catch (NumberFormatException e) {
                throw new IOException("Failed to deserialize timestamp as instant: " + timestamp);
            }
        }
    }
}
