# dbdcx_thread_attach(start_argument: i32) -> ()
#
# Attaches a fresh worker instance to a thread reserved by dbdcx_thread_create (worker contract, Threads And Stacks).
# The start argument is wasi-libc's pthread start descriptor, whose first two fields are the initial stack pointer
# and the TLS base of the reserved thread; wasi_thread_start reads the same two fields.
#
# This must be assembly: it sets Wasm globals, and it must not touch the stack before __stack_pointer is set, since
# a new instance starts with the stack pointer of the owner's main thread.

	.globaltype	__stack_pointer, i32
	.globaltype	__tls_base, i32

	.export_name	dbdcx_thread_attach, dbdcx_thread_attach
	.globl	dbdcx_thread_attach
	.type	dbdcx_thread_attach,@function
dbdcx_thread_attach:
	.functype	dbdcx_thread_attach (i32) -> ()
	local.get	0
	i32.load	0
	global.set	__stack_pointer
	local.get	0
	i32.load	4
	global.set	__tls_base
	end_function
