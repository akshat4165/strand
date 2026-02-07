/*
 * void strand_switch(void **save_sp, void *load_sp)
 *
 * Saves the callee-saved registers on the current stack, stores the stack
 * pointer through save_sp, then does the reverse with load_sp. As far as the
 * compiler can tell this is an ordinary call, so everything else is already
 * saved or dead. No system call is involved, unlike swapcontext().
 *
 * strand_boot is where a new task's first switch "returns" to.
 */
#ifdef __APPLE__
#define SYM(x) _##x
#define HIDDEN(x) .private_extern SYM(x)
#else
#define SYM(x) x
#define HIDDEN(x) .hidden SYM(x)
#endif

.text
.globl SYM(strand_switch)
.globl SYM(strand_boot)
HIDDEN(strand_switch)
HIDDEN(strand_boot)
.balign 16

#if defined(__aarch64__)

SYM(strand_switch):
    sub  sp, sp, #160
    stp  x19, x20, [sp, #0]
    stp  x21, x22, [sp, #16]
    stp  x23, x24, [sp, #32]
    stp  x25, x26, [sp, #48]
    stp  x27, x28, [sp, #64]
    stp  x29, x30, [sp, #80]
    stp  d8,  d9,  [sp, #96]
    stp  d10, d11, [sp, #112]
    stp  d12, d13, [sp, #128]
    stp  d14, d15, [sp, #144]
    mov  x9, sp
    str  x9, [x0]
    mov  sp, x1
    ldp  x19, x20, [sp, #0]
    ldp  x21, x22, [sp, #16]
    ldp  x23, x24, [sp, #32]
    ldp  x25, x26, [sp, #48]
    ldp  x27, x28, [sp, #64]
    ldp  x29, x30, [sp, #80]
    ldp  d8,  d9,  [sp, #96]
    ldp  d10, d11, [sp, #112]
    ldp  d12, d13, [sp, #128]
    ldp  d14, d15, [sp, #144]
    add  sp, sp, #160
    ret

.balign 16
SYM(strand_boot):
    mov  x0, x19                /* the task, planted by task_new() */
    bl   SYM(strand_task_main)
    brk  #1                     /* never returns */

#elif defined(__x86_64__)

SYM(strand_switch):
    pushq %rbp
    pushq %rbx
    pushq %r12
    pushq %r13
    pushq %r14
    pushq %r15
    subq  $8, %rsp
    stmxcsr (%rsp)              /* rounding modes are callee-saved too */
    fnstcw  4(%rsp)
    movq  %rsp, (%rdi)
    movq  %rsi, %rsp
    ldmxcsr (%rsp)
    fldcw   4(%rsp)
    addq  $8, %rsp
    popq  %r15
    popq  %r14
    popq  %r13
    popq  %r12
    popq  %rbx
    popq  %rbp
    ret

.balign 16
SYM(strand_boot):
    movq  %r12, %rdi
#ifdef __APPLE__
    callq SYM(strand_task_main)
#else
    callq strand_task_main@PLT
#endif
    ud2

#else
#error "strand supports AArch64 and x86-64"
#endif

#ifdef __linux__
.section .note.GNU-stack, "", %progbits
#endif
