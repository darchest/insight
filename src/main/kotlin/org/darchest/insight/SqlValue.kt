/*
 * Copyright 2021-2024, Darchest and contributors.
 * Licensed under the Apache License, Version 2.0
 */

package org.darchest.insight

import java.sql.ResultSet

abstract class SqlValue<javaType: Any, sqlT: SqlType>(val javaClass: Class<javaType>, val sqlType: sqlT): SqlToken {

	val sqlClass: Class<out sqlT> = sqlType::class.java

	var sqlDataSource: SqlDataSource? = null
	var codeName = ""

	fun fullCodeName(): String {
        val source = sqlDataSource ?: return codeName
        val join = source.joined ?: return codeName
        return join.codeName + codeName
	}

	enum class State { NOT_SET, READED, VALUE_SET, EXPR_SET }

	open var state = State.NOT_SET

	@Suppress("UNCHECKED_CAST")
	open suspend fun getValue(): javaType? {
		if (state == State.NOT_SET)
			throw RuntimeException("Value isn't set")
		return SqlTypeConvertersRegistry.sqlToJava(sqlClass, javaClass, resultSet!!, resultSetInd!!) as? javaType?
	}

	suspend fun getAsAny(): Any? = getValue()

	fun asc() = SortInfo(this, SortInfo.Direction.ASC)
	fun desc() = SortInfo(this, SortInfo.Direction.DESC)

	var resultSet: ResultSet? = null
	var resultSetInd: Int? = null

	fun setResultSetData(rs: ResultSet?, ind: Int?) {
		resultSet = rs
		resultSetInd = ind
		state = State.READED
	}

	var innerColumnsGetted = false

	fun innerColumns(array: MutableCollection<SqlValue<*, *>>) {
		if (array is DependencyTraversal) {
			if (array.visited.add(this)) fillByInnerColumns(array)
			return
		}
		if (!innerColumnsGetted) {
			innerColumnsGetted = true
			fillByInnerColumns(array)
		}
	}

	/** Physical inputs, including join keys. Independent of the SQL builder's traversal state. */
	fun referencedColumns(): Set<TableColumn<*, *>> {
		val traversal = DependencyTraversal()
		innerColumns(traversal)
		return traversal.filterIsInstance<TableColumn<*, *>>().toSet()
	}

	private class DependencyTraversal : ArrayList<SqlValue<*, *>>() {
		val visited = mutableSetOf<SqlValue<*, *>>()
	}

	open fun fillByInnerColumns(array: MutableCollection<SqlValue<*, *>>) { }

	open fun collectReferencedSources(out: MutableSet<SqlDataSource>) { }
}
