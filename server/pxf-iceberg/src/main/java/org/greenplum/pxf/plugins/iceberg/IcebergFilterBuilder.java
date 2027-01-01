package org.greenplum.pxf.plugins.iceberg;

import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.greenplum.pxf.api.filter.CollectionOperandNode;
import org.greenplum.pxf.api.filter.ColumnIndexOperandNode;
import org.greenplum.pxf.api.filter.FilterParser;
import org.greenplum.pxf.api.filter.Node;
import org.greenplum.pxf.api.filter.OperandNode;
import org.greenplum.pxf.api.filter.Operator;
import org.greenplum.pxf.api.filter.OperatorNode;
import org.greenplum.pxf.api.io.DataType;
import org.greenplum.pxf.api.utilities.ColumnDescriptor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;

/**
 * Translates the predicate of a query to an Iceberg expression that is used
 * to skip files and row groups.
 * <p>
 * The database evaluates the predicate again on every row, so the expression
 * may keep too much but must never skip a matching row. Whatever Iceberg
 * might compare differently from the database is therefore left out:
 * <ul>
 * <li>order comparisons of text, which depend on the collation;</li>
 * <li>CHAR columns, where trailing blanks are not significant;</li>
 * <li>floating point, because of NaN, negative zero and rounding;</li>
 * <li>timestamps with time zone, which depend on the session.</li>
 * </ul>
 */
class IcebergFilterBuilder {

    private static final Logger LOG = LoggerFactory.getLogger(IcebergFilterBuilder.class);

    private final List<ColumnDescriptor> descriptors;
    private final Schema schema;
    private final Schema tableSchema;

    /**
     * @param schema       the schema that the query reads
     * @param tableSchema  the current schema of the table, by whose names
     *                     Iceberg plans the scan. A column that has another
     *                     name there cannot be used: the same expression is
     *                     later applied to the data files by this name.
     */
    IcebergFilterBuilder(List<ColumnDescriptor> descriptors, Schema schema, Schema tableSchema) {
        this.descriptors = descriptors;
        this.schema = schema;
        this.tableSchema = tableSchema;
    }

    Expression build(String filter) {
        Expression expression = null;
        try {
            expression = translate(new FilterParser().parse(filter), false);
        } catch (Exception e) {
            // for example a data type the parser does not know
            LOG.debug("Reading without the filter {}", filter, e);
        }
        LOG.debug("Iceberg filter for {}: {}", filter, expression);
        return expression == null ? Expressions.alwaysTrue() : expression;
    }

    /**
     * @param exact whether the result must be equivalent to the node. Dropping
     *              one side of an AND widens the result, which is wrong under NOT.
     * @return the expression, or null if it cannot be translated
     */
    private Expression translate(Node node, boolean exact) {
        if (!(node instanceof OperatorNode)) {
            return null;
        }
        OperatorNode operatorNode = (OperatorNode) node;
        switch (operatorNode.getOperator()) {
            case AND: {
                Expression left = translate(node.getLeft(), exact);
                Expression right = translate(node.getRight(), exact);
                if (left == null || right == null) {
                    return exact ? null : left == null ? right : left;
                }
                return Expressions.and(left, right);
            }
            case OR: {
                Expression left = translate(node.getLeft(), exact);
                Expression right = translate(node.getRight(), exact);
                return left == null || right == null ? null : Expressions.or(left, right);
            }
            case NOT: {
                Expression child = translate(node.getLeft(), true);
                return child == null ? null : Expressions.not(child);
            }
            default:
                return comparison(operatorNode);
        }
    }

    private Expression comparison(OperatorNode node) {
        if (!(node.getLeft() instanceof ColumnIndexOperandNode)) {
            return null;
        }
        ColumnDescriptor descriptor = descriptors.get(node.getColumnIndexOperand().index());
        Types.NestedField column = schema.asStruct().field(descriptor.columnName());
        if (column == null || !column.type().isPrimitiveType()) {
            return null;
        }
        Types.NestedField current = tableSchema.findField(column.fieldId());
        if (current == null || !current.name().equals(column.name()) || !current.type().equals(column.type())) {
            return null;
        }
        String name = column.name();
        Operator operator = node.getOperator();
        if (operator == Operator.IS_NULL) {
            return Expressions.isNull(name);
        }
        if (operator == Operator.IS_NOT_NULL) {
            return Expressions.notNull(name);
        }

        OperandNode operand = node.getValueOperand();
        if (operand == null || descriptor.getDataType() == DataType.BPCHAR) {
            return null;
        }
        if (operator == Operator.IN) {
            if (!(operand instanceof CollectionOperandNode)) {
                return null;
            }
            List<Object> values = new ArrayList<>();
            for (String text : ((CollectionOperandNode) operand).getData()) {
                Object value = literal(text, column.type());
                if (value == null) {
                    return null;
                }
                values.add(value);
            }
            return Expressions.in(name, values);
        }

        Object value = literal(operand.toString(), column.type());
        if (value == null) {
            return null;
        }
        boolean ordered = column.type().typeId() != Type.TypeID.STRING;
        switch (operator) {
            case EQUALS:
                return Expressions.equal(name, value);
            case NOT_EQUALS:
                return Expressions.notEqual(name, value);
            case LESS_THAN:
                return ordered ? Expressions.lessThan(name, value) : null;
            case LESS_THAN_OR_EQUAL:
                return ordered ? Expressions.lessThanOrEqual(name, value) : null;
            case GREATER_THAN:
                return ordered ? Expressions.greaterThan(name, value) : null;
            case GREATER_THAN_OR_EQUAL:
                return ordered ? Expressions.greaterThanOrEqual(name, value) : null;
            default:
                return null;
        }
    }

    private static Object literal(String text, Type type) {
        try {
            switch (type.typeId()) {
                case INTEGER:
                case LONG:
                    return Long.parseLong(text);
                case STRING:
                    return text;
                case DECIMAL:
                    return new BigDecimal(text).setScale(((Types.DecimalType) type).scale(), RoundingMode.UNNECESSARY);
                case DATE:
                    return LocalDate.parse(text).toString();
                case TIMESTAMP:
                    return ((Types.TimestampType) type).shouldAdjustToUTC() ? null
                            : LocalDateTime.parse(text.replace(' ', 'T')).toString();
                default:
                    return null;
            }
        } catch (RuntimeException e) {
            // infinity, years before Christ, more decimal places than the column has
            return null;
        }
    }
}
