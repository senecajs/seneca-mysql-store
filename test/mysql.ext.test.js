'use strict'

const Async = require('async')
const Assert = require('node:assert/strict')
const { make_it } = require('./support/helpers')

const scratch = {}

function extendTest (settings) {
  const { script, seneca: si } = settings

  const { describe } = script
  const it = make_it(script)

  describe('Extended tests', function () {
    it('Extended tests', function (done) {
      Async.series(
        {
          removeAll: function (next) {
            var foo = si.make({name$: 'foo'})
            foo.remove$({all$: true}, function (err, res) {
              Assert.ok(!err)
              next()
            })
          },
          listEmpty: function (next) {
            var foo = si.make({name$: 'foo'})
            foo.list$({}, function (err, res) {
              Assert.ok(!err)
              Assert.equal(res.length, 0)
              next()
            })
          },
          insert2: function (next) {
            var foo = si.make({name$: 'foo'})
            foo.p1 = 'v1'

            foo.save$(foo, function (err, foo) {
              Assert.ok(!err)
              Assert.notEqual(foo.id, null)
              Assert.equal(foo.p1, 'v1')
              scratch.foo1 = foo
              next()
            })
          },
          list1: function (next) {
            scratch.foo1.list$({}, function (err, res) {
              Assert.ok(!err)
              Assert.equal(res.length, 1)
              next()
            })
          },

          list2: function (next) {
            scratch.foo1.list$({id: scratch.foo1.id}, function (err, res) {
              Assert.ok(!err)
              Assert.equal(res.length, 1)
              next()
            })
          },
          load1: function (next) {
            scratch.foo1.load$({id: scratch.foo1.id}, function (err, res) {
              Assert.ok(!err)
              Assert.notEqual(res.id, null)
              next()
            })
          },

          update: function (next) {
            scratch.foo1.p1 = 'v2'

            scratch.foo1.save$(function (err, foo) {
              Assert.ok(!err)
              Assert.notEqual(foo.id, null)
              Assert.equal(foo.p1, 'v2')
              next()
            })
          },

          load2: function (next) {
            scratch.foo1.load$({id: scratch.foo1.id}, function (err, res) {
              Assert.ok(!err)
              Assert.equal(res.p1, 'v2')
              next()
            })
          },

          insertwithsafe: function (next) {
            var foo = si.make({name$: 'foo'})
            foo.p1 = 'v3'

            foo.save$(function (err, foo) {
              Assert.ok(!err)
              Assert.notEqual(foo.id, null)
              Assert.equal(foo.p1, 'v3')
              scratch.foo2 = foo
              next()
            })
          },

          list3: function (next) {
            scratch.foo2.list$({id: scratch.foo2.id}, function (err, res) {
              Assert.ok(!err)
              Assert.equal(res.length, 1)
              next()
            })
          },

          list4: function (next) {
            scratch.foo2.list$({id: scratch.foo2.id, limit$: 1}, function (err, res) {
              Assert.ok(!err)
              Assert.equal(res.length, 1)
              next()
            })
          },

          remove1: function (next) {
            scratch.foo2.remove$({id: scratch.foo2.id}, function (err) {
              Assert.ok(!err)
              next()
            })
          },

          list5: function (next) {
            var foo = si.make('foo')
            foo.list$({}, function (err, res) {
              Assert.ok(!err)
              Assert.equal(res.length, 1)
              next()
            })
          },

          reportAllErrors: function (next) {
            const foo = si.make('foo')
            foo.missing_attribute = 'v1'


            const BAD_FIELD_ERROR_CODE = 'ER_BAD_FIELD_ERROR'
            const stdoutWrite = process.stdout.write

            process.stdout.write = output => {
              if ('string' === typeof output &&
                output.includes(BAD_FIELD_ERROR_CODE)) {
                return
              }

              return stdoutWrite.apply(process.stdout, [output])
            }


            foo.save$(function (err, foo1) {
              process.stdout.write = stdoutWrite

              Assert.notEqual(err, null)
              // Seneca 4 replies with the original driver error.
              // mysql2 keeps the code in err.code.
              Assert.ok(BAD_FIELD_ERROR_CODE === err.code ||
                err.message.includes(BAD_FIELD_ERROR_CODE))

              return next()
            })
          }
        },
        function (err, out) {
          Assert.ok(!err)
          done()
        })
    })
  })
}

module.exports.extendTest = extendTest
