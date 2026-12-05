/* jslint node: true */
/* Copyright (c) 2012 Mircea Alexandru */
/*
 * These tests assume a MySQL database/structure is already created.
 * execute script/schema.sql to create
 */

const NodeTest = require('node:test')
const Assert = require('node:assert/strict')
const Seneca = require('seneca')
const Shared = require('@seneca/store-test')
const Extra = require('./mysql.ext.test.js')
const Autoincrement = require('./mysql.autoincrement.test.js')

const { describe, it, before, after } = NodeTest

const { intern } = require('../lib/intern')

const DbConfig = require('./support/db/config')


// The pool's typeCast reads a TINYINT(1) column, MySQL's BOOLEAN, as a
// boolean when it holds 0 or 1. It needs no database.
describe('cast_bool', function () {
  const tiny = (val) => ({ type: 'TINY', length: 1, string: () => val })
  const next = () => 'next'

  it('reads 0 and 1 in a TINYINT(1) column as false and true', function () {
    Assert.equal(intern.cast_bool(tiny('0'), next), false)
    Assert.equal(intern.cast_bool(tiny('1'), next), true)
  })

  it('keeps any other TINYINT(1) value a number, and null as null', function () {
    Assert.equal(intern.cast_bool(tiny('2'), next), 2)
    Assert.equal(intern.cast_bool(tiny('-1'), next), -1)
    Assert.equal(intern.cast_bool(tiny(null), next), null)
  })

  it('leaves other columns to the driver', function () {
    const wide = { type: 'TINY', length: 4, string: () => '1' }
    const text = { type: 'VAR_STRING', length: 255, string: () => '1' }
    Assert.equal(intern.cast_bool(wide, next), 'next')
    Assert.equal(intern.cast_bool(text, next), 'next')
  })
})

describe('MySQL suite tests ', function () {
  const si = makeSeneca({ mysqlStoreOpts: DbConfig })

  before(() => new Promise((resolve, reject) =>
    si.ready((err) => err ? reject(err) : resolve())))

  after(() => new Promise((resolve, reject) =>
    si.close((err) => err ? reject(err) : resolve())))

  Shared.basictest({
    seneca: si,
    script: NodeTest
  })

  Shared.sorttest({
    seneca: si,
    script: NodeTest
  })

  Shared.limitstest({
    seneca: si,
    script: NodeTest
  })

  Shared.sqltest({
    seneca: si,
    script: NodeTest
  })

  Shared.upserttest({
    seneca: si,
    script: NodeTest
  })

  Extra.extendTest({
    seneca: si,
    script: NodeTest
  })
})

describe('MySQL autoincrement tests ', function () {
  const incrementConfig = Object.assign(
    {}, DbConfig, {
      map: {'-/-/incremental': '*'},
      auto_increment: true
    }
  )

  const si2 = makeSeneca({ mysqlStoreOpts: incrementConfig })


  before(() => new Promise((resolve, reject) =>
    si2.ready((err) => err ? reject(err) : resolve())))

  after(() => new Promise((resolve, reject) =>
    si2.close((err) => err ? reject(err) : resolve())))

  Autoincrement.autoincrementTest({
    seneca: si2,
    script: NodeTest
  })
})


function makeSeneca (opts = {}) {
  const si = Seneca()

  si.use('@seneca/entity', { mem_store: false })

  const { mysqlStoreOpts = {} } = opts
  si.use(require('../mysql-store.js'), mysqlStoreOpts)

  return si
}

