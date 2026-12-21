/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.plugin.deltalake.transactionlog.statistics;

import com.fasterxml.jackson.databind.json.JsonMapper;
import com.google.common.collect.ImmutableSet;
import io.airlift.json.JsonMapperProvider;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.local.LocalInputFile;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.plugin.deltalake.DeltaLakeColumnHandle;
import io.trino.plugin.deltalake.DeltaLakeColumnProjectionInfo;
import io.trino.plugin.deltalake.DeltaLakeConfig;
import io.trino.plugin.deltalake.transactionlog.AddFileEntry;
import io.trino.plugin.deltalake.transactionlog.DeltaLakeTransactionLogEntry;
import io.trino.plugin.deltalake.transactionlog.MetadataEntry;
import io.trino.plugin.deltalake.transactionlog.ProtocolEntry;
import io.trino.plugin.deltalake.transactionlog.checkpoint.CheckpointEntryIterator;
import io.trino.plugin.deltalake.transactionlog.checkpoint.CheckpointSchemaManager;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.type.VarcharType;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;

import static com.google.common.base.Predicates.alwaysTrue;
import static com.google.common.collect.Iterators.getOnlyElement;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.plugin.deltalake.DeltaLakeColumnType.REGULAR;
import static io.trino.plugin.deltalake.DeltaLakeMetadata.createStatisticsPredicate;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.serializeStatsAsJson;
import static io.trino.plugin.deltalake.transactionlog.checkpoint.CheckpointEntryIterator.EntryType.METADATA;
import static io.trino.plugin.deltalake.transactionlog.checkpoint.CheckpointEntryIterator.EntryType.PROTOCOL;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.Decimals.encodeScaledValue;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.lang.Float.floatToIntBits;
import static java.time.ZoneOffset.UTC;
import static org.assertj.core.api.Assertions.assertThat;

public class TestDeltaLakeFileStatistics
{
    private final JsonMapper jsonMapper = new JsonMapperProvider().get();

    @Test
    public void testParseJsonStatistics()
            throws Exception
    {
        File statsFile = new File(getClass().getResource("all_type_statistics.json").toURI());
        DeltaLakeFileStatistics fileStatistics = jsonMapper.readValue(statsFile, DeltaLakeJsonFileStatistics.class);
        testStatisticsValues(fileStatistics);
    }

    @Test
    void testTightBoundsJsonRoundTrip()
            throws Exception
    {
        DeltaLakeJsonFileStatistics wideBounds = DeltaLakeJsonFileStatistics.create("{\"numRecords\":5,\"tightBounds\":false}");
        assertThat(wideBounds.getTightBounds()).contains(false);
        assertThat(DeltaLakeJsonFileStatistics.create(serializeStatsAsJson(wideBounds))).isEqualTo(wideBounds);

        DeltaLakeJsonFileStatistics tightBounds = DeltaLakeJsonFileStatistics.create("{\"numRecords\":5,\"tightBounds\":true}");
        assertThat(tightBounds.getTightBounds()).contains(true);
        assertThat(DeltaLakeJsonFileStatistics.create(serializeStatsAsJson(tightBounds))).isEqualTo(tightBounds);
    }

    @Test
    void testMissingTightBounds()
            throws Exception
    {
        DeltaLakeJsonFileStatistics statistics = new DeltaLakeJsonFileStatistics(Optional.of(5L), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty());
        assertThat(statistics.getTightBounds()).isEmpty();
        assertThat(serializeStatsAsJson(statistics)).doesNotContain("tightBounds");
        assertThat(DeltaLakeJsonFileStatistics.create("{\"numRecords\":5}")).isEqualTo(statistics);
        assertThat(DeltaLakeJsonFileStatistics.create("{\"numRecords\":5,\"tightBounds\":null}")).isEqualTo(statistics);
        assertThat(new DeltaLakeParquetFileStatistics(Optional.of(5L), Optional.empty(), Optional.empty(), Optional.empty()).getTightBounds()).isEmpty();
    }

    @Test
    public void testParseParquetStatistics()
            throws Exception
    {
        File statsFile = new File(getClass().getResource("/databricks73/pruning/parquet_struct_statistics/_delta_log/00000000000000000010.checkpoint.parquet").toURI());

        TypeManager typeManager = TESTING_TYPE_MANAGER;
        CheckpointSchemaManager checkpointSchemaManager = new CheckpointSchemaManager(typeManager);

        TrinoInputFile checkpointFile = new LocalInputFile(statsFile);

        CheckpointEntryIterator metadataEntryIterator = new CheckpointEntryIterator(
                checkpointFile,
                SESSION,
                checkpointFile.length(),
                checkpointSchemaManager,
                typeManager,
                ImmutableSet.of(METADATA),
                Optional.empty(),
                Optional.empty(),
                new FileFormatDataSourceStats(),
                ParquetReaderOptions.defaultOptions(),
                true,
                new DeltaLakeConfig().getDomainCompactionThreshold(),
                TupleDomain.all(),
                Optional.empty());
        MetadataEntry metadataEntry = getOnlyElement(metadataEntryIterator).getMetaData();
        CheckpointEntryIterator protocolEntryIterator = new CheckpointEntryIterator(
                checkpointFile,
                SESSION,
                checkpointFile.length(),
                checkpointSchemaManager,
                typeManager,
                ImmutableSet.of(PROTOCOL),
                Optional.empty(),
                Optional.empty(),
                new FileFormatDataSourceStats(),
                ParquetReaderOptions.defaultOptions(),
                true,
                new DeltaLakeConfig().getDomainCompactionThreshold(),
                TupleDomain.all(),
                Optional.empty());
        ProtocolEntry protocolEntry = getOnlyElement(protocolEntryIterator).getProtocol();

        CheckpointEntryIterator checkpointEntryIterator = new CheckpointEntryIterator(
                checkpointFile,
                SESSION,
                checkpointFile.length(),
                checkpointSchemaManager,
                typeManager,
                ImmutableSet.of(CheckpointEntryIterator.EntryType.ADD),
                Optional.of(metadataEntry),
                Optional.of(protocolEntry),
                new FileFormatDataSourceStats(),
                ParquetReaderOptions.defaultOptions(),
                true,
                new DeltaLakeConfig().getDomainCompactionThreshold(),
                TupleDomain.all(),
                Optional.of(alwaysTrue()));
        DeltaLakeTransactionLogEntry matchingAddFileEntry = null;
        while (checkpointEntryIterator.hasNext()) {
            DeltaLakeTransactionLogEntry entry = checkpointEntryIterator.next();
            if (entry.getAdd() != null && entry.getAdd().getPath().contains("part-00000-17951bea-0d04-43c1-979c-ea1fac19b382-c000.snappy.parquet")) {
                assertThat(matchingAddFileEntry).isNull();
                matchingAddFileEntry = entry;
            }
        }
        assertThat(matchingAddFileEntry).isNotNull();
        assertThat(matchingAddFileEntry.getAdd().getStats()).isPresent();
        testStatisticsValues(matchingAddFileEntry.getAdd().getStats().get());
    }

    private static void testStatisticsValues(DeltaLakeFileStatistics fileStatistics)
    {
        assertThat(fileStatistics.getNumRecords()).isEqualTo(Optional.of(1L));
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("byt", TINYINT, OptionalInt.empty(), "byt", TINYINT, REGULAR, Optional.empty()))).isEqualTo(Optional.of(42L));
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("dat", DATE, OptionalInt.empty(), "dat", DATE, REGULAR, Optional.empty()))).isEqualTo(Optional.of(LocalDate.parse("5000-01-01").toEpochDay()));
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("dec_long", DecimalType.createDecimalType(25, 3), OptionalInt.empty(), "dec_long", DecimalType.createDecimalType(25, 3), REGULAR, Optional.empty()))).isEqualTo(Optional.of(encodeScaledValue(new BigDecimal("999999999999.123"), 3)));
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("dec_short", DecimalType.createDecimalType(5, 1), OptionalInt.empty(), "dec_short", DecimalType.createDecimalType(5, 1), REGULAR, Optional.empty()))).isEqualTo(Optional.of(new BigDecimal("10.1").unscaledValue().longValueExact()));
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("dou", DoubleType.DOUBLE, OptionalInt.empty(), "dou", DoubleType.DOUBLE, REGULAR, Optional.empty()))).isEqualTo(Optional.of(0.321));
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("fl", REAL, OptionalInt.empty(), "fl", REAL, REGULAR, Optional.empty()))).isEqualTo(Optional.of((long) floatToIntBits(0.123f)));
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("in", INTEGER, OptionalInt.empty(), "in", INTEGER, REGULAR, Optional.empty()))).isEqualTo(Optional.of(20000000L));
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("l", BIGINT, OptionalInt.empty(), "l", BIGINT, REGULAR, Optional.empty()))).isEqualTo(Optional.of(10000000L));
        Type rowType = RowType.rowType(RowType.field("s1", INTEGER), RowType.field("s2", VarcharType.createUnboundedVarcharType()));
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("row", rowType, OptionalInt.empty(), "row", rowType, REGULAR, Optional.empty()))).isEqualTo(Optional.empty());
        DeltaLakeColumnHandle rowS1 = new DeltaLakeColumnHandle(
                "row",
                rowType,
                OptionalInt.empty(),
                "row",
                rowType,
                REGULAR,
                Optional.of(new DeltaLakeColumnProjectionInfo(INTEGER, List.of(0), List.of("s1"))));
        DeltaLakeColumnHandle rowS2 = new DeltaLakeColumnHandle(
                "row",
                rowType,
                OptionalInt.empty(),
                "row",
                rowType,
                REGULAR,
                Optional.of(new DeltaLakeColumnProjectionInfo(VarcharType.createUnboundedVarcharType(), List.of(1), List.of("s2"))));
        assertThat(fileStatistics.getMinColumnValue(rowS1)).isEqualTo(Optional.of(1L));
        assertThat(fileStatistics.getMaxColumnValue(rowS1)).isEqualTo(Optional.of(1L));
        assertThat(fileStatistics.getMinColumnValue(rowS2)).isEqualTo(Optional.of(utf8Slice("a")));
        assertThat(fileStatistics.getMaxColumnValue(rowS2)).isEqualTo(Optional.of(utf8Slice("a")));
        assertThat(fileStatistics.getNullCount(rowS1)).isEqualTo(Optional.of(0L));
        assertThat(fileStatistics.getNullCount(rowS2)).isEqualTo(Optional.of(0L));
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("arr", new ArrayType(INTEGER), OptionalInt.empty(), "arr", new ArrayType(INTEGER), REGULAR, Optional.empty()))).isEqualTo(Optional.empty());
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("m", new MapType(INTEGER, VarcharType.createUnboundedVarcharType(), new TypeOperators()), OptionalInt.empty(), "m", new MapType(INTEGER, VarcharType.createUnboundedVarcharType(), new TypeOperators()), REGULAR, Optional.empty()))).isEqualTo(Optional.empty());
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("sh", SMALLINT, OptionalInt.empty(), "sh", SMALLINT, REGULAR, Optional.empty()))).isEqualTo(Optional.of(123L));
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("str", VarcharType.createUnboundedVarcharType(), OptionalInt.empty(), "str", VarcharType.createUnboundedVarcharType(), REGULAR, Optional.empty()))).isEqualTo(Optional.of(utf8Slice("a")));
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("ts", TIMESTAMP_TZ_MILLIS, OptionalInt.empty(), "ts", TIMESTAMP_TZ_MILLIS, REGULAR, Optional.empty()))).isEqualTo(Optional.of(packDateTimeWithZone(LocalDateTime.parse("2960-10-31T01:00:00.000").toInstant(UTC).toEpochMilli(), UTC_KEY)));
        // Unsupported types: return empty statistics, even if stats technically exist
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("bool", BOOLEAN, OptionalInt.empty(), "bool", BOOLEAN, REGULAR, Optional.empty()))).isEqualTo(Optional.empty());
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("bin", VARBINARY, OptionalInt.empty(), "bin", VARBINARY, REGULAR, Optional.empty()))).isEqualTo(Optional.empty());
    }

    @Test
    void testNestedJsonStatisticsColumnMappingAndCaseInsensitivity()
            throws Exception
    {
        DeltaLakeJsonFileStatistics stats = DeltaLakeJsonFileStatistics.create(
                """
                {
                  "numRecords": 3,
                  "minValues": {
                    "Col-Meta": {"Col-V": "val_1", "Inner": {"X": 10}}
                  },
                  "maxValues": {
                    "Col-Meta": {"Col-V": "val_3", "Inner": {"X": 30}}
                  },
                  "nullCount": {
                    "Col-Meta": {"Col-V": 0, "Inner": {"X": 1}}
                  }
                }
                """);

        Type innerType = RowType.rowType(RowType.field("x", INTEGER));
        Type metaType = RowType.rowType(
                RowType.field("v", VarcharType.createUnboundedVarcharType()),
                RowType.field("inner", innerType));
        Type metaPhysicalType = RowType.rowType(
                RowType.field("col-v", VarcharType.createUnboundedVarcharType()),
                RowType.field("inner", innerType));

        DeltaLakeColumnHandle vColumn = new DeltaLakeColumnHandle(
                "meta",
                metaType,
                OptionalInt.empty(),
                "col-meta",
                metaPhysicalType,
                REGULAR,
                Optional.of(new DeltaLakeColumnProjectionInfo(VarcharType.createUnboundedVarcharType(), List.of(0), List.of("col-v"))));
        assertThat(stats.getMinColumnValue(vColumn)).isEqualTo(Optional.of(utf8Slice("val_1")));
        assertThat(stats.getMaxColumnValue(vColumn)).isEqualTo(Optional.of(utf8Slice("val_3")));
        assertThat(stats.getNullCount(vColumn)).isEqualTo(Optional.of(0L));

        DeltaLakeColumnHandle xColumn = new DeltaLakeColumnHandle(
                "meta",
                metaType,
                OptionalInt.empty(),
                "col-meta",
                metaPhysicalType,
                REGULAR,
                Optional.of(new DeltaLakeColumnProjectionInfo(INTEGER, List.of(1, 0), List.of("inner", "x"))));
        assertThat(stats.getMinColumnValue(xColumn)).isEqualTo(Optional.of(10L));
        assertThat(stats.getMaxColumnValue(xColumn)).isEqualTo(Optional.of(30L));
        assertThat(stats.getNullCount(xColumn)).isEqualTo(Optional.of(1L));

        DeltaLakeColumnHandle missingField = new DeltaLakeColumnHandle(
                "meta",
                metaType,
                OptionalInt.empty(),
                "col-meta",
                metaPhysicalType,
                REGULAR,
                Optional.of(new DeltaLakeColumnProjectionInfo(INTEGER, List.of(2), List.of("missing"))));
        assertThat(stats.getMinColumnValue(missingField)).isEmpty();
        assertThat(stats.getMaxColumnValue(missingField)).isEmpty();
        assertThat(stats.getNullCount(missingField)).isEmpty();
    }

    @Test
    void testJsonDecimalStatisticsPreservePrecision()
            throws Exception
    {
        DeltaLakeJsonFileStatistics stats = DeltaLakeJsonFileStatistics.create(
                """
                {
                  "numRecords": 1,
                  "minValues": {
                    "d": 1234567890123456.78,
                    "p": {"d": 1234567890123456.78}
                  },
                  "maxValues": {
                    "d": 1234567890123456.78,
                    "p": {"d": 1234567890123456.78}
                  },
                  "nullCount": {
                    "d": 0,
                    "p": {"d": 0}
                  }
                }
                """);

        DecimalType decimalType = DecimalType.createDecimalType(18, 2);
        Object expected = new BigDecimal("1234567890123456.78").unscaledValue().longValueExact();

        DeltaLakeColumnHandle topLevel = new DeltaLakeColumnHandle("d", decimalType, OptionalInt.empty(), "d", decimalType, REGULAR, Optional.empty());
        assertThat(stats.getMinColumnValue(topLevel)).isEqualTo(Optional.of(expected));
        assertThat(stats.getMaxColumnValue(topLevel)).isEqualTo(Optional.of(expected));

        Type rowType = RowType.rowType(RowType.field("d", decimalType));
        DeltaLakeColumnHandle nested = new DeltaLakeColumnHandle(
                "p",
                rowType,
                OptionalInt.empty(),
                "p",
                rowType,
                REGULAR,
                Optional.of(new DeltaLakeColumnProjectionInfo(decimalType, List.of(0), List.of("d"))));
        assertThat(stats.getMinColumnValue(nested)).isEqualTo(Optional.of(expected));
        assertThat(stats.getMaxColumnValue(nested)).isEqualTo(Optional.of(expected));
    }

    @Test
    void testNestedNullCountAndStatisticsPredicate()
    {
        Type rowType = RowType.rowType(RowType.field("child", INTEGER));
        DeltaLakeColumnHandle childColumn = new DeltaLakeColumnHandle(
                "parent",
                rowType,
                OptionalInt.empty(),
                "col-parent",
                RowType.rowType(RowType.field("col-child", INTEGER)),
                REGULAR,
                Optional.of(new DeltaLakeColumnProjectionInfo(INTEGER, List.of(0), List.of("col-child"))));

        AddFileEntry noNulls = addFileWithJsonStats(
                """
                {
                  "numRecords": 2,
                  "minValues": {"col-parent": {"col-child": 10}},
                  "maxValues": {"col-parent": {"col-child": 20}},
                  "nullCount": {"col-parent": {"col-child": 0}}
                }
                """);
        TupleDomain<DeltaLakeColumnHandle> noNullsPredicate = createStatisticsPredicate(noNulls, List.of(childColumn));
        assertThat(noNullsPredicate.overlaps(TupleDomain.withColumnDomains(Map.of(childColumn, Domain.onlyNull(INTEGER))))).isFalse();
        assertThat(noNullsPredicate.overlaps(TupleDomain.withColumnDomains(Map.of(childColumn, Domain.notNull(INTEGER))))).isTrue();
        assertThat(noNullsPredicate.overlaps(TupleDomain.withColumnDomains(Map.of(childColumn, Domain.singleValue(INTEGER, 15L))))).isTrue();
        assertThat(noNullsPredicate.overlaps(TupleDomain.withColumnDomains(Map.of(childColumn, Domain.singleValue(INTEGER, 25L))))).isFalse();

        AddFileEntry allNulls = addFileWithJsonStats(
                """
                {
                  "numRecords": 2,
                  "minValues": {},
                  "maxValues": {},
                  "nullCount": {"col-parent": {"col-child": 2}}
                }
                """);
        TupleDomain<DeltaLakeColumnHandle> allNullsPredicate = createStatisticsPredicate(allNulls, List.of(childColumn));
        assertThat(allNullsPredicate.getDomains().orElseThrow().get(childColumn)).isEqualTo(Domain.onlyNull(INTEGER));
        assertThat(allNullsPredicate.overlaps(TupleDomain.withColumnDomains(Map.of(childColumn, Domain.onlyNull(INTEGER))))).isTrue();
        assertThat(allNullsPredicate.overlaps(TupleDomain.withColumnDomains(Map.of(childColumn, Domain.notNull(INTEGER))))).isFalse();

        AddFileEntry missingStats = addFileWithJsonStats(
                """
                {
                  "numRecords": 2,
                  "minValues": {},
                  "maxValues": {},
                  "nullCount": {}
                }
                """);
        TupleDomain<DeltaLakeColumnHandle> missingPredicate = createStatisticsPredicate(missingStats, List.of(childColumn));
        assertThat(missingPredicate.isAll()).isTrue();

        AddFileEntry partialNulls = addFileWithJsonStats(
                """
                {
                  "numRecords": 3,
                  "minValues": {"col-parent": {"col-child": 10}},
                  "maxValues": {"col-parent": {"col-child": 20}},
                  "nullCount": {"col-parent": {"col-child": 1}}
                }
                """);
        TupleDomain<DeltaLakeColumnHandle> partialNullsPredicate = createStatisticsPredicate(partialNulls, List.of(childColumn));
        assertThat(partialNullsPredicate.getDomains().orElseThrow().get(childColumn))
                .isEqualTo(Domain.create(ValueSet.ofRanges(Range.range(INTEGER, 10L, true, 20L, true)), true));
        assertThat(partialNullsPredicate.overlaps(TupleDomain.withColumnDomains(Map.of(childColumn, Domain.onlyNull(INTEGER))))).isTrue();
        assertThat(partialNullsPredicate.overlaps(TupleDomain.withColumnDomains(Map.of(childColumn, Domain.singleValue(INTEGER, 5L))))).isFalse();
    }

    private static AddFileEntry addFileWithJsonStats(String jsonStats)
    {
        return new AddFileEntry(
                "file.parquet",
                Map.of(),
                Map.of(),
                100L,
                0L,
                true,
                Optional.of(jsonStats),
                Optional.empty(),
                Map.of(),
                Optional.empty());
    }
}
