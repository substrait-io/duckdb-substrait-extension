//===----------------------------------------------------------------------===//
//                         DuckDB
//
// to_substrait.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "custom_extensions/custom_extensions.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/table_index.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/planner/bound_result_modifier.hpp"
#include "duckdb/planner/expression.hpp"
#include "duckdb/planner/joinside.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/planner/table_filter.hpp"
#include "substrait/algebra.pb.h"
#include "substrait/plan.pb.h"
#include <string>
#include <unordered_map>

namespace duckdb {
class BoundAggregateFunction;

class DuckDBToSubstrait {
public:
	explicit DuckDBToSubstrait(ClientContext &context, LogicalOperator &dop, bool strict_p,
	                           vector<Identifier> plan_names_p = {})
	    : context(context), strict(strict_p), plan_names(std::move(plan_names_p)) {
		TransformPlan(dop);
	};

	~DuckDBToSubstrait() {
		plan.Clear();
	}
	//! Serializes the substrait plan to a string
	string SerializeToString() const;
	string SerializeToJson() const;
	//! Throws if the plan references a virtual scan column such as rowid, which Substrait cannot express.
	//! Must run before column bindings are resolved.
	static void VerifyNoVirtualColumnReferences(LogicalOperator &plan);

private:
	//! Transform DuckDB Plan to Substrait Plan
	void TransformPlan(LogicalOperator &dop);
	//! Registers a function
	uint64_t RegisterFunction(const std::string &name, vector<::substrait::Type> &args_types);
	uint64_t RegisterAggregateFunction(const BoundAggregateFunction &function, optional_ptr<FunctionData> bind_data,
	                                   google::protobuf::RepeatedPtrField<substrait::FunctionArgument> &arguments,
	                                   vector<substrait::Type> &arg_types);
	//! Creates a reference to a table column
	static void CreateFieldRef(substrait::Expression *expr, uint64_t col_idx);
	//! A reference to a scan column, following the column index into struct fields.
	static void CreateFieldRef(substrait::Expression *expr, const ColumnIndex &column);
	//! The type of what a column index reaches, following it into struct fields.
	static LogicalType ScanColumnType(const ColumnIndex &column, const vector<LogicalType> &types);
	//! In case of struct types we might we do DFS to get all names
	static vector<string> DepthFirstNames(const LogicalType &type);
	static void DepthFirstNamesRecurse(vector<string> &names, const LogicalType &type);
	static substrait::Expression_Literal ToExpressionLiteral(const substrait::Expression &expr);
	static void SetTableSchema(const TableCatalogEntry &table, substrait::NamedStruct *schema);
	static void SetNamedTable(const TableCatalogEntry &table, substrait::WriteRel *writeRel);

	//! Transforms Relation Root
	substrait::RelRoot *TransformRootOp(LogicalOperator &dop);
	//! Transforms Common Table Expressions (at root level)
	LogicalOperator *TransformCTE(LogicalMaterializedCTE &dop);

	//! Methods to Transform Logical Operators to Substrait Relations
	substrait::Rel *TransformOp(LogicalOperator &dop);
	substrait::Rel *TransformFilter(LogicalOperator &dop);
	substrait::Rel *TransformProjection(LogicalOperator &dop);
	substrait::Rel *TransformTopN(LogicalOperator &dop);
	substrait::Rel *TransformLimit(LogicalOperator &dop);
	substrait::Rel *TransformOrderBy(LogicalOperator &dop);
	substrait::Rel *TransformComparisonJoin(LogicalOperator &dop);
	substrait::Rel *TransformDuplicateEliminatedGet(LogicalOperator &dop);
	substrait::Rel *TransformAggregateGroup(LogicalOperator &dop);
	substrait::Rel *TransformWindow(LogicalOperator &dop);
	substrait::Rel *TransformExpressionGet(LogicalOperator &dop);
	substrait::Rel *TransformGet(LogicalOperator &dop);
	substrait::Rel *TransformCrossProduct(LogicalOperator &dop);
	substrait::Rel *TransformUnion(LogicalOperator &dop);
	substrait::Rel *TransformDistinct(LogicalOperator &dop);
	substrait::Rel *CreateSetOperation(LogicalOperator &child_op, substrait::SetRel_SetOp set_op_type);
	substrait::Rel *TransformExcept(LogicalOperator &dop);
	substrait::Rel *TransformIntersect(LogicalOperator &dop);
	substrait::Rel *TransformCreateTable(LogicalOperator &dop);
	static substrait::WriteRel_CreateMode TransformOnCreateConflict(OnCreateConflict on_conflict);
	substrait::Rel *TransformInsertTable(LogicalOperator &dop);
	substrait::Rel *TransformDeleteTable(LogicalOperator &dop);
	substrait::Rel *TransformCTERef(LogicalOperator &dop);
	static vector<LogicalType>::size_type GetColumnCount(LogicalOperator &dop);
	//! Returns the RelCommon of the concrete relation held by rel, or nullptr for
	//! relation types that are never produced by this transformer.
	static substrait::RelCommon *GetRelCommon(substrait::Rel &rel);
	static substrait::Rel *TransformDummyScan();
	substrait::Rel *TransformEmptyResult(LogicalOperator &dop);
	static substrait::RelCommon *CreateOutputMapping(vector<int32_t> vector);
	static bool IsPassthroughProjection(LogicalProjection &dproj, idx_t child_column_count, bool &needs_output_mapping);
	//! Methods to transform different LogicalGet Types (e.g., Table, Parquet)
	//! To Substrait;
	void TransformTableScanToSubstrait(LogicalGet &dget, substrait::ReadRel *sget, TableCatalogEntry &table) const;
	void TransformParquetScanToSubstrait(LogicalGet &dget, substrait::ReadRel *sget, BindInfo &bind_info,
	                                     const FunctionData &bind_data) const;

	//! Methods to transform DuckDBConstants to Substrait Expressions
	static void TransformConstant(const Value &dval, substrait::Expression &sexpr);
	static void TransformTinyInt(const Value &dval, substrait::Expression &sexpr);
	static void TransformInteger(const Value &dval, substrait::Expression &sexpr);
	static void TransformDouble(const Value &dval, substrait::Expression &sexpr);
	static void TransformBigInt(const Value &dval, substrait::Expression &sexpr);
	static void TransformDate(const Value &dval, substrait::Expression &sexpr);
	static void TransformVarchar(const Value &dval, substrait::Expression &sexpr);
	static void TransformBoolean(const Value &dval, substrait::Expression &sexpr);
	static void TransformDecimal(const Value &dval, substrait::Expression &sexpr);
	static void TransformHugeInt(const Value &dval, substrait::Expression &sexpr);
	static void TransformSmallInt(const Value &dval, substrait::Expression &sexpr);
	static void TransformFloat(const Value &dval, substrait::Expression &sexpr);
	static void TransformTime(const Value &dval, substrait::Expression &sexpr);
	static void TransformInterval(const Value &dval, substrait::Expression &sexpr);
	static void TransformTimestamp(const Value &dval, substrait::Expression &sexpr);
	static void TransformTimestampTz(const Value &dval, substrait::Expression &sexpr);
	static void TransformEnum(const Value &dval, substrait::Expression &sexpr);

	//! Methods to transform a DuckDB Expression to a Substrait Expression
	void TransformExpr(Expression &dexpr, substrait::Expression &sexpr, uint64_t col_offset = 0);
	void TransformBoundRefExpression(Expression &dexpr, substrait::Expression &sexpr, uint64_t col_offset);
	void TransformCastExpression(Expression &dexpr, substrait::Expression &sexpr, uint64_t col_offset);
	void TransformFunctionExpression(Expression &dexpr, substrait::Expression &sexpr, uint64_t col_offset);
	static void TransformConstantExpression(Expression &dexpr, substrait::Expression &sexpr);
	void TransformComparisonExpression(Expression &dexpr, substrait::Expression &sexpr, uint64_t col_offset = 0);
	void TransformBetweenExpression(Expression &dexpr, substrait::Expression &sexpr, uint64_t col_offset = 0);
	void TransformConjunctionExpression(Expression &dexpr, substrait::Expression &sexpr, uint64_t col_offset);
	void TransformNotNullExpression(Expression &dexpr, substrait::Expression &sexpr, uint64_t col_offset);
	void TransformIsNullExpression(Expression &dexpr, substrait::Expression &sexpr, uint64_t col_offset);
	void TransformNotExpression(Expression &dexpr, substrait::Expression &sexpr, uint64_t col_offset);
	void TransformCoalesceExpression(Expression &dexpr, substrait::Expression &sexpr, uint64_t col_offset);
	void TransformCaseExpression(Expression &dexpr, substrait::Expression &sexpr, uint64_t col_offset = 0);
	void TransformInExpression(Expression &dexpr, substrait::Expression &sexpr, uint64_t col_offset = 0);
	//! Transforms a DuckDB Logical Type into a Substrait Type
	static substrait::Type DuckToSubstraitType(const LogicalType &type, BaseStatistics *column_statistics = nullptr,
	                                           bool not_null = false);

	//! Methods to transform DuckDB Filters to Substrait Expression
	substrait::Expression *TransformFilter(uint64_t col_idx, const LogicalType &column_type, const TableFilter &dfilter,
	                                       const LogicalType &return_type);
	substrait::Expression *TransformIsNotNullFilter(uint64_t col_idx, const LogicalType &column_type,
	                                                const TableFilter &dfilter, const LogicalType &return_type);
	substrait::Expression *TransformIsNullFilter(uint64_t col_idx, const LogicalType &column_type,
	                                             const TableFilter &dfilter, const LogicalType &return_type);
	substrait::Expression *TransformConjunctionAndFilter(uint64_t col_idx, const LogicalType &column_type,
	                                                     const TableFilter &dfilter, const LogicalType &return_type);
	substrait::Expression *TransformConjunctionOrFilter(uint64_t col_idx, const LogicalType &column_type,
	                                                    const TableFilter &dfilter, const LogicalType &return_type);
		substrait::Expression *TransformConstantComparisonFilter(uint64_t col_idx, const LogicalType &column_type,
	                                                         const TableFilter &dfilter, const LogicalType &return_type);
		substrait::Expression *TransformStructExtractFilter(uint64_t col_idx, const LogicalType &column_type, const TableFilter &dfilter, const LogicalType &return_type);
		substrait::Expression *TransformExpressionFilter(uint64_t col_idx, const LogicalType &column_type, const TableFilter &dfilter, const LogicalType &return_type);
	substrait::Expression *TransformMultiColumnFilter(const TableFilter &dfilter, const vector<ColumnIndex> &column_ids);
	//! The scan columns a table filter's bound references stand for, including the struct field each one
	//! reaches into. Set while a filter is transformed and empty otherwise.
	vector<ColumnIndex> filter_columns;
		substrait::Expression *TransformInFilter(uint64_t col_idx, const LogicalType &column_type, const TableFilter &dfilter, const LogicalType &return_type);
	substrait::Expression *TransformDynamicFilter(uint64_t col_idx, const LogicalType &column_type, const TableFilter &dfilter, const LogicalType &return_type);


	//! Transforms DuckDB Join Conditions to Substrait Expression
	substrait::Expression *TransformJoinCond(const JoinCondition &dcond, uint64_t left_ncol);
	//! Transforms DuckDB Sort Order to Substrait Sort Order
	void TransformOrder(const BoundOrderByNode &dordf, substrait::SortField &sordf);

	static void AllocateFunctionArgument(substrait::Expression_ScalarFunction *scalar_fun,
	                                     substrait::Expression *value);
	static std::string &RemapFunctionName(std::string &function_name);
	static bool IsExtractFunction(const string &function_name);

	//! Creates a Conjunction
	template <typename T, typename FUNC>
	substrait::Expression *CreateConjunction(T &source, const FUNC f, const string &name = "and") {
		substrait::Expression *res = nullptr;
		for (auto &ele : source) {
			auto child_expression = f(ele);
			// Skip null expressions (filters that cannot be pushed down)
			if (!child_expression) {
				continue;
			}
			if (!res) {
				res = child_expression;
			} else {

				auto temp_expr = new substrait::Expression();
				auto scalar_fun = temp_expr->mutable_scalar_function();
				LogicalType boolean_type(LogicalTypeId::BOOLEAN);

				vector<::substrait::Type> args_types {DuckToSubstraitType(boolean_type),
				                                      DuckToSubstraitType(boolean_type)};

				scalar_fun->set_function_reference(RegisterFunction(name, args_types));
				*scalar_fun->mutable_output_type() = DuckToSubstraitType(boolean_type);
				AllocateFunctionArgument(scalar_fun, res);
				AllocateFunctionArgument(scalar_fun, child_expression);
				res = temp_expr;
			}
		}
		return res;
	}

	//! State of an enclosing duplicate eliminated join (LOGICAL_DELIM_JOIN) that is needed
	//! to expand the duplicate eliminated get scans (LOGICAL_DELIM_GET) within it.
	struct DuplicateEliminationSource {
		//! The child of the join whose duplicate eliminated column values feed the gets.
		LogicalOperator *data_side;
		//! Positions of the duplicate eliminated columns within the data side's output.
		vector<idx_t> column_indices;
		//! Plan-unique identifier tying the saved computation hint on the join's data side
		//! to the loaded computation hints on the copies emitted for its gets.
		int32_t computation_id;
	};
	//! The duplicate eliminated joins enclosing the operator currently being transformed,
	//! innermost last.
	vector<DuplicateEliminationSource> duplicate_elimination_sources;
	//! Last plan-unique computation id handed out for saved/loaded computation hints.
	int32_t last_computation_id = 0;

	//! Variables used to register functions
	unordered_map<string, uint64_t> functions_map;
	unordered_map<string, uint64_t> extension_urn_map;

	//! Remapped DuckDB functions names to Substrait compatible function names
	static const unordered_map<std::string, std::string> function_names_remap;
	static const case_insensitive_set_t valid_extract_subfields;
	//! Variable that holds information about yaml function extensions
	static const SubstraitCustomFunctions custom_functions;
	uint64_t last_function_id = 1;
	uint64_t last_urn_id = 1;
	//! The substrait Plan
	substrait::Plan plan;
	ClientContext &context;
	//! Map the CTE index to the Substrait reference
	vector<TableIndex> cte_indices;
	//! If we are generating a query plan on strict mode we will error if
	//! things don't go perfectly shiny
	bool strict;
	//! Output column names from the planner (fallback when no projection in plan)
	vector<Identifier> plan_names;
	string errors;
};
} // namespace duckdb
