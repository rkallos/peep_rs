//! NIF resources: terms that own a Rust value.
//!
//! Registered and read here rather than through Rustler, which finds a
//! resource's type in a hash map every time it decodes one.

use rustler::sys::{
    c_void, enif_alloc_resource, enif_get_resource, enif_make_resource, enif_open_resource_type,
    enif_release_resource, ErlNifEnv, ErlNifResourceFlags, ErlNifResourceType,
};
use rustler::{Env, Term};
use std::ffi::CStr;
use std::mem::size_of;
use std::ptr;
use std::sync::atomic::{AtomicPtr, Ordering};

/// Where a type's resource type is kept once `open` has registered it.
pub struct ResourceType(AtomicPtr<ErlNifResourceType>);

impl ResourceType {
    pub const fn new() -> Self {
        ResourceType(AtomicPtr::new(ptr::null_mut()))
    }
}

/// A value that a term can own.
///
/// # Safety
///
/// `resource_type` returns a static that no other type's impl returns. An
/// impl for a generic type can't: it has one static for every instantiation.
pub unsafe trait Resource: Sized {
    /// The name ERTS knows the resource type by.
    const NAME: &'static CStr;

    fn resource_type() -> &'static ResourceType;
}

/// A resource holds a pointer to its value rather than the value, read and
/// written unaligned, so that nothing depends on how ERTS aligns a resource.
type Boxed<T> = *mut T;

/// Registers `T`'s resource type. Only for the NIF library's `load` callback.
pub fn open<T: Resource>(env: Env) -> bool {
    let resource_type = unsafe {
        enif_open_resource_type(
            env.as_c_arg(),
            ptr::null(),
            T::NAME.as_ptr(),
            Some(destructor::<T>),
            ErlNifResourceFlags::ERL_NIF_RT_CREATE,
            ptr::null_mut(),
        )
    };

    T::resource_type()
        .0
        .store(resource_type.cast_mut(), Ordering::Relaxed);
    !resource_type.is_null()
}

unsafe extern "C" fn destructor<T>(_env: *mut ErlNifEnv, resource: *mut c_void) {
    drop(Box::from_raw(resource.cast::<Boxed<T>>().read_unaligned()));
}

/// A term that owns `value`, which is dropped once the term is collected.
pub fn make<T: Resource>(env: Env, value: T) -> Term {
    unsafe {
        let resource_type = T::resource_type().0.load(Ordering::Relaxed);
        let resource = enif_alloc_resource(resource_type, size_of::<Boxed<T>>());
        resource
            .cast::<Boxed<T>>()
            .write_unaligned(Box::into_raw(Box::new(value)));

        // The term keeps the resource alive from here on.
        let term = enif_make_resource(env.as_c_arg(), resource);
        enif_release_resource(resource);
        Term::new(env, term)
    }
}

/// The value owned by a term from `make`. `None` for any other term.
#[inline]
pub fn get<'a, T: Resource>(term: Term<'a>) -> Option<&'a T> {
    let mut resource = ptr::null();
    let found = unsafe {
        enif_get_resource(
            term.get_env().as_c_arg(),
            term.as_c_arg(),
            T::resource_type().0.load(Ordering::Relaxed),
            &mut resource,
        )
    };

    // The term outlives 'a, and its resource the term.
    (found == 1).then(|| unsafe { &*resource.cast::<Boxed<T>>().read_unaligned() })
}
