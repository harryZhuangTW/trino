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

import io.airlift.log.Logger;
import io.airlift.slice.SizeOf;
import io.trino.plugin.deltalake.DeltaLakeColumnHandle;
import io.trino.plugin.deltalake.DeltaLakeColumnProjectionInfo;
import io.trino.plugin.deltalake.transactionlog.CanonicalColumnName;
import io.trino.plugin.deltalake.transactionlog.TransactionLogAccess;
import io.trino.spi.block.Block;
import io.trino.spi.block.SqlMap;
import io.trino.spi.block.SqlRow;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import static com.google.common.base.MoreObjects.toStringHelper;
import static io.airlift.slice.SizeOf.estimatedSizeOf;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogAccess.toCanonicalNameKeyedMap;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.TypeUtils.readNativeValue;
import static java.util.Objects.requireNonNull;

public class DeltaLakeParquetFileStatistics
        implements DeltaLakeFileStatistics
{
    private static final Logger log = Logger.get(DeltaLakeParquetFileStatistics.class);
    private static final long INSTANCE_SIZE = instanceSize(DeltaLakeParquetFileStatistics.class);

    private final Optional<Long> numRecords;
    private final Optional<Map<CanonicalColumnName, Object>> minValues;
    private final Optional<Map<CanonicalColumnName, Object>> maxValues;
    private final Optional<Map<CanonicalColumnName, Object>> nullCount;
    private final Optional<Boolean> tightBounds;

    public DeltaLakeParquetFileStatistics(
            Optional<Long> numRecords,
            Optional<Map<String, Object>> minValues,
            Optional<Map<String, Object>> maxValues,
            Optional<Map<String, Object>> nullCount)
    {
        this(numRecords, minValues, maxValues, nullCount, Optional.empty());
    }

    public DeltaLakeParquetFileStatistics(
            Optional<Long> numRecords,
            Optional<Map<String, Object>> minValues,
            Optional<Map<String, Object>> maxValues,
            Optional<Map<String, Object>> nullCount,
            Optional<Boolean> tightBounds)
    {
        this.numRecords = requireNonNull(numRecords, "numRecords is null");
        requireNonNull(minValues, "minValues is null");
        requireNonNull(maxValues, "maxValues is null");
        requireNonNull(nullCount, "nullCount is null");
        // Re-use CanonicalColumnName for min/max/null maps to benefit from cached hashCode
        Map<String, CanonicalColumnName> canonicalColumnNames = DeltaLakeFileStatistics.getCanonicalColumnNames(minValues, maxValues, nullCount);
        this.minValues = minValues.map(minValuesMap -> toCanonicalNameKeyedMap(minValuesMap, canonicalColumnNames));
        this.maxValues = maxValues.map(maxValuesMap -> toCanonicalNameKeyedMap(maxValuesMap, canonicalColumnNames));
        this.nullCount = nullCount.map(nullCountMap -> toCanonicalNameKeyedMap(nullCountMap, canonicalColumnNames));
        this.tightBounds = requireNonNull(tightBounds, "tightBounds is null");
    }

    @Override
    public Optional<Long> getNumRecords()
    {
        return numRecords;
    }

    @Override
    public Optional<Map<String, Object>> getMinValues()
    {
        return minValues.map(TransactionLogAccess::toOriginalNameKeyedMap);
    }

    @Override
    public Optional<Map<String, Object>> getMaxValues()
    {
        return maxValues.map(TransactionLogAccess::toOriginalNameKeyedMap);
    }

    @Override
    public Optional<Map<String, Object>> getNullCount()
    {
        return nullCount.map(TransactionLogAccess::toOriginalNameKeyedMap);
    }

    @Override
    public Optional<Boolean> getTightBounds()
    {
        return tightBounds;
    }

    @Override
    public Optional<Object> getMaxColumnValue(DeltaLakeColumnHandle columnHandle)
    {
        return getStat(columnHandle, maxValues, false);
    }

    @Override
    public Optional<Object> getMinColumnValue(DeltaLakeColumnHandle columnHandle)
    {
        return getStat(columnHandle, minValues, false);
    }

    @Override
    public Optional<Long> getNullCount(String columnName)
    {
        return getStat(columnName, nullCount).map(o -> Long.valueOf(o.toString()));
    }

    @Override
    public Optional<Long> getNullCount(DeltaLakeColumnHandle columnHandle)
    {
        if (columnHandle.isBaseColumn()) {
            return getNullCount(columnHandle.basePhysicalColumnName());
        }
        return getStat(columnHandle, nullCount, true).map(o -> Long.valueOf(o.toString()));
    }

    private Optional<Object> getStat(DeltaLakeColumnHandle columnHandle, Optional<Map<CanonicalColumnName, Object>> stats, boolean isNullCount)
    {
        if (columnHandle.isBaseColumn()) {
            return getStat(columnHandle.basePhysicalColumnName(), stats);
        }
        if (stats.isEmpty()) {
            return Optional.empty();
        }
        Object current = stats.get().get(new CanonicalColumnName(columnHandle.basePhysicalColumnName()));
        if (current == null) {
            return Optional.empty();
        }
        Type currentType = columnHandle.basePhysicalType();
        DeltaLakeColumnProjectionInfo projectionInfo = columnHandle.projectionInfo().orElseThrow();
        List<Integer> dereferenceIndices = projectionInfo.dereferenceIndices();
        for (int i = 0; i < dereferenceIndices.size(); i++) {
            int fieldIndex = dereferenceIndices.get(i);
            if (!(current instanceof SqlRow sqlRow) || !(currentType instanceof RowType rowType)) {
                return Optional.empty();
            }
            if (fieldIndex < 0 || fieldIndex >= sqlRow.getFieldCount() || fieldIndex >= rowType.getFields().size()) {
                return Optional.empty();
            }
            ValueBlock fieldBlock = sqlRow.getUnderlyingFieldBlock(fieldIndex);
            int fieldPosition = sqlRow.getUnderlyingFieldPosition(fieldIndex);
            if (fieldBlock.isNull(fieldPosition)) {
                return Optional.empty();
            }
            currentType = rowType.getFields().get(fieldIndex).getType();
            if (i < dereferenceIndices.size() - 1) {
                if (!(currentType instanceof RowType innerRowType)) {
                    return Optional.empty();
                }
                current = innerRowType.getObject(fieldBlock, fieldPosition);
            }
            else {
                if (currentType instanceof RowType || currentType instanceof ArrayType || currentType instanceof MapType) {
                    log.debug("Skipping statistics value for column with complex value type: %s", columnHandle.qualifiedPhysicalName());
                    return Optional.empty();
                }
                if (isNullCount) {
                    return Optional.of(BIGINT.getLong(fieldBlock, fieldPosition));
                }
                if (currentType instanceof TimestampWithTimeZoneType) {
                    return Optional.empty();
                }
                return Optional.of(readNativeValue(currentType, fieldBlock, fieldPosition));
            }
        }
        return Optional.empty();
    }

    private Optional<Object> getStat(String columnName, Optional<Map<CanonicalColumnName, Object>> stats)
    {
        if (stats.isEmpty()) {
            return Optional.empty();
        }
        CanonicalColumnName canonicalColumnName = new CanonicalColumnName(columnName);
        Object contents = stats.get().get(canonicalColumnName);
        if (contents == null) {
            return Optional.empty();
        }
        if (contents instanceof List || contents instanceof Map || contents instanceof Block || contents instanceof SqlMap || contents instanceof SqlRow) {
            log.debug("Skipping statistics value for column with complex value type: %s", columnName);
            return Optional.empty();
        }
        return Optional.of(contents);
    }

    @Override
    public long getRetainedSizeInBytes()
    {
        long totalSize = INSTANCE_SIZE;
        if (minValues.isPresent()) {
            totalSize += estimatedSizeOf(minValues.get(), CanonicalColumnName::getRetainedSize, DeltaLakeParquetFileStatistics::sizeOfMinMaxStatsEntry);
        }
        if (maxValues.isPresent()) {
            totalSize += estimatedSizeOf(maxValues.get(), CanonicalColumnName::getRetainedSize, DeltaLakeParquetFileStatistics::sizeOfMinMaxStatsEntry);
        }
        if (nullCount.isPresent()) {
            totalSize += estimatedSizeOf(nullCount.get(), CanonicalColumnName::getRetainedSize, DeltaLakeParquetFileStatistics::sizeOfNullCountStatsEntry);
        }
        return totalSize;
    }

    private static long sizeOfMinMaxStatsEntry(Object value)
    {
        if (value instanceof Block block) {
            return block.getRetainedSizeInBytes();
        }

        return SizeOf.sizeOfObjectArray(1);
    }

    private static long sizeOfNullCountStatsEntry(Object value)
    {
        if (value instanceof Block block) {
            return block.getRetainedSizeInBytes();
        }

        return SizeOf.sizeOfLongArray(1);
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        DeltaLakeParquetFileStatistics that = (DeltaLakeParquetFileStatistics) o;
        return Objects.equals(numRecords, that.numRecords) &&
                Objects.equals(minValues, that.minValues) &&
                Objects.equals(maxValues, that.maxValues) &&
                Objects.equals(nullCount, that.nullCount) &&
                Objects.equals(tightBounds, that.tightBounds);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(numRecords, minValues, maxValues, nullCount, tightBounds);
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("numRecords", numRecords)
                .add("minValues", minValues)
                .add("maxValues", maxValues)
                .add("nullCount", nullCount)
                .add("tightBounds", tightBounds)
                .toString();
    }
}
