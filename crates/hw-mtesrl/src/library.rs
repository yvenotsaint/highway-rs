//! The library itself: the only place in this crate that uses `unsafe`.
//!
//! The declarations cover the functions that are called here and no others. In particular
//! none of the functions that send a transaction is declared.

use std::ffi::{c_char, c_int, CStr, CString};
use std::mem::ManuallyDrop;
use std::path::Path;
use std::rc::Rc;

use crate::error::{code, readable, Error, CONNECT};
use crate::params::ConnectParams;
use crate::structure::{Structure, Table};

/// The library asks for at least 256 bytes. More costs nothing.
const ERROR_TEXT_SIZE: usize = 4096;
/// Bytes of the length in front of a reply's data.
const LENGTH_SIZE: usize = 4;

/// A reply: the length of its data as an `i32`, then the data.
type Message = u8;

type ConnectFn = unsafe extern "system" fn(*const c_char, *mut c_char) -> i32;
type NumberFn = unsafe extern "system" fn(i32) -> i32;
type StructureFn = unsafe extern "system" fn(i32, i32, *mut *mut Message) -> i32;
type OpenFn =
    unsafe extern "system" fn(i32, *const c_char, *const c_char, c_int, *mut *mut Message) -> i32;
type AddFn = unsafe extern "system" fn(i32, i32, i32) -> i32;
type RefreshFn = unsafe extern "system" fn(i32, *mut *mut Message) -> i32;
type CloseFn = unsafe extern "system" fn(i32, i32) -> i32;
type ErrorTextFn = unsafe extern "system" fn(i32, *const c_char) -> *const c_char;
type VersionFn = unsafe extern "system" fn() -> *const c_char;

/// The library, loaded into this process. It stays loaded until the process ends, because it
/// may have started threads that still run its code.
///
/// It is neither `Send` nor `Sync`, and neither is a [`Connection`] made from it. That is
/// what keeps a connection on one thread.
// INVARIANT: each pointer has the C type of its name in `_module`, which is never unloaded.
pub struct Library {
    connect: ConnectFn,
    disconnect: NumberFn,
    structure: StructureFn,
    open_table: OpenFn,
    add_table: AddFn,
    refresh: RefreshFn,
    close_table: CloseFn,
    error_text: ErrorTextFn,
    version: VersionFn,
    _module: ManuallyDrop<libloading::Library>,
}

impl Library {
    /// Load the library from an absolute path.
    ///
    /// The code in this file runs with all rights of this process, so the path must come
    /// from the operator. A relative path is refused: the system would search for it.
    pub fn load(path: &Path) -> Result<Rc<Self>, Error> {
        if !path.is_absolute() {
            let path = path.display();
            return Err(Error::Load(format!("{path} is not an absolute path")));
        }
        // SAFETY: the operator vouches for the file. Its start-up code has no requirements.
        let module = unsafe { libloading::Library::new(path) };
        let module = ManuallyDrop::new(module.map_err(|e| Error::Load(e.to_string()))?);
        Ok(Rc::new(Self {
            connect: symbol(&module, "MTEConnect")?,
            disconnect: symbol(&module, "MTEDisconnect")?,
            structure: symbol(&module, "MTEStructureEx")?,
            open_table: symbol(&module, "MTEOpenTable")?,
            add_table: symbol(&module, "MTEAddTable")?,
            refresh: symbol(&module, "MTERefresh")?,
            close_table: symbol(&module, "MTECloseTable")?,
            error_text: symbol(&module, "MTEErrorMsgEx")?,
            version: symbol(&module, "MTEGetVersion")?,
            _module: module,
        }))
    }

    /// The version of the library, as it describes itself.
    #[must_use]
    pub fn version(&self) -> String {
        // SAFETY: the function takes nothing and may be called at any time.
        let text = unsafe { (self.version)() };
        // SAFETY: the library returns null or a constant text that ends with a NUL.
        unsafe { copy_text(text) }.unwrap_or_else(|| "unknown".into())
    }

    /// The library's text for an error code.
    #[must_use]
    pub fn error_text(&self, code: i32) -> String {
        // SAFETY: the language ends with a NUL and the function only reads it.
        let text = unsafe { (self.error_text)(code, c"English".as_ptr()) };
        // SAFETY: the library returns null or a constant text that ends with a NUL.
        unsafe { copy_text(text) }.unwrap_or_else(|| "no description".into())
    }

    /// Log in. This blocks until the server answers or the library gives up.
    pub fn connect(self: &Rc<Self>, params: &ConnectParams) -> Result<Connection, Error> {
        let mut text = vec![0u8; ERROR_TEXT_SIZE];
        let params = params.as_c_str().as_ptr();
        // SAFETY: `params` ends with a NUL and is only read. `text` is writable and larger
        // than the 256 bytes that the library may write.
        let id = unsafe { (self.connect)(params, text.as_mut_ptr().cast()) };
        if id < 0 {
            let message = text.split(|byte| *byte == 0).next().unwrap_or_default();
            return Err(self.failure(CONNECT, id, readable(message)));
        }
        Ok(Connection {
            library: Rc::clone(self),
            id,
            usable: true,
        })
    }

    /// The error for `code`, with the text of the server if there is one.
    fn failure(&self, call: &'static str, code: i32, text: String) -> Error {
        let text = if text.is_empty() {
            self.error_text(code)
        } else {
            text
        };
        Error::Call { call, code, text }
    }

    fn check(&self, call: &'static str, result: i32) -> Result<i32, Error> {
        if result < 0 {
            return Err(self.failure(call, result, String::new()));
        }
        Ok(result)
    }
}

/// Look up a function. `T` is the function pointer type above that declares `name`.
fn symbol<T: Copy>(module: &libloading::Library, name: &str) -> Result<T, Error> {
    // SAFETY: every caller in `Library::load` pairs a name with its own declaration, and the
    // pointer is used only while the module is loaded, which is always.
    let found = unsafe { module.get::<T>(name.as_bytes()) };
    found
        .map(|symbol| *symbol)
        .map_err(|e| Error::Load(e.to_string()))
}

/// Copy a text that belongs to the library.
///
/// # Safety
///
/// `text` is null, or points to a text that ends with a NUL and does not change meanwhile.
unsafe fn copy_text(text: *const c_char) -> Option<String> {
    if text.is_null() {
        return None;
    }
    // SAFETY: not null, and the caller guarantees the rest.
    let text = unsafe { CStr::from_ptr(text) };
    Some(readable(text.to_bytes()))
}

/// An open table. Valid only for the connection that opened it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableHandle(i32);

/// One session with the server. Dropping it logs out.
///
/// A session is never repaired. After any error drop it and connect again.
// INVARIANT: `id` is connected until `drop`, and all calls come from the connecting thread.
pub struct Connection {
    library: Rc<Library>,
    id: i32,
    /// False once a refresh was prepared but not sent: the library then refuses all calls.
    usable: bool,
}

impl Connection {
    /// Ask for the description of all tables.
    pub fn structure(&mut self) -> Result<Structure, Error> {
        self.check_usable()?;
        let mut reply = std::ptr::null_mut();
        // SAFETY: `id` is connected, this is its thread, and `reply` is writable.
        let result =
            unsafe { (self.library.structure)(self.id, Structure::REQUEST, &raw mut reply) };
        let data = self.reply("structure", result, reply)?;
        Ok(Structure::parse(data)?)
    }

    /// Open a table and get all of its rows, for [`crate::decode_open`]. `params` come from
    /// [`Table::open_params`].
    pub fn open(&mut self, table: &Table, params: &str) -> Result<(TableHandle, &[u8]), Error> {
        self.open_table(table, params, 1)
    }

    /// Open a table and get only its first rows, or none. The others come with the refreshes.
    /// For tables that are too large for one reply.
    pub fn open_in_parts(
        &mut self,
        table: &Table,
        params: &str,
    ) -> Result<(TableHandle, &[u8]), Error> {
        self.open_table(table, params, 0)
    }

    fn open_table(
        &mut self,
        table: &Table,
        params: &str,
        complete: c_int,
    ) -> Result<(TableHandle, &[u8]), Error> {
        self.check_usable()?;
        let as_text = |text: &str| {
            CString::new(text).map_err(|_| Error::Params("a table parameter has a NUL".into()))
        };
        let name = as_text(&table.name)?;
        let params = as_text(params)?;
        let mut reply = std::ptr::null_mut();
        // SAFETY: `id` is connected, this is its thread, both texts end with a NUL and are
        // only read, and `reply` is writable.
        let result = unsafe {
            let (name, params) = (name.as_ptr(), params.as_ptr());
            (self.library.open_table)(self.id, name, params, complete, &raw mut reply)
        };
        let data = self.reply("open table", result, reply)?;
        Ok((TableHandle(result), data))
    }

    /// Get the changes of several tables, for [`crate::decode_refresh`]. Each table has a
    /// reference of your choice, which comes back with its changes.
    ///
    /// The library forbids any other call between naming the tables and asking for the
    /// changes. That is why both happen here.
    pub fn refresh(&mut self, tables: &[(TableHandle, i32)]) -> Result<&[u8], Error> {
        self.check_usable()?;
        self.usable = tables.is_empty();
        for (TableHandle(table), reference) in tables {
            // SAFETY: `id` is connected and this is its thread.
            let result = unsafe { (self.library.add_table)(self.id, *table, *reference) };
            self.library.check("add table", result)?;
        }
        let mut reply = std::ptr::null_mut();
        // SAFETY: `id` is connected, this is its thread, and `reply` is writable.
        let result = unsafe { (self.library.refresh)(self.id, &raw mut reply) };
        self.usable = true;
        self.reply("refresh", result, reply)
    }

    /// Close a table.
    pub fn close(&mut self, TableHandle(table): TableHandle) -> Result<(), Error> {
        self.check_usable()?;
        // SAFETY: `id` is connected and this is its thread.
        let result = unsafe { (self.library.close_table)(self.id, table) };
        self.library.check("close table", result).map(drop)
    }

    fn check_usable(&self) -> Result<(), Error> {
        if self.usable {
            Ok(())
        } else {
            Err(Error::Unusable)
        }
    }

    /// The data of the reply to the call that has just returned `result`.
    fn reply(
        &mut self,
        call: &'static str,
        result: i32,
        reply: *const Message,
    ) -> Result<&[u8], Error> {
        // Only this error has a text in the reply.
        if result < 0 && (result != code::TRADING_SYSTEM || reply.is_null()) {
            return Err(self.library.failure(call, result, String::new()));
        }
        // SAFETY: the call has just set `reply`, or left it null. The result borrows `self`
        // mutably, so no other call can replace the data while it is in use.
        let data = unsafe { message_data(reply) }.ok_or(Error::NoReply(call))?;
        if result < 0 {
            return Err(self.library.failure(call, result, readable(data)));
        }
        Ok(data)
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        // SAFETY: `id` is connected, this is its thread, and nothing uses it afterwards. The
        // result is of no use here: there is nothing left to do about a failed logout.
        unsafe { (self.library.disconnect)(self.id) };
    }
}

/// The data of a reply, or `None` if the pointer or its length is not valid.
///
/// # Safety
///
/// `message` is null, or points to an `i32` that is followed by as many readable bytes as it
/// says. Neither changes during `'a`.
unsafe fn message_data<'a>(message: *const Message) -> Option<&'a [u8]> {
    if message.is_null() {
        return None;
    }
    // SAFETY: not null, and the caller guarantees a readable `i32`.
    let length = unsafe { message.cast::<i32>().read_unaligned() };
    let length = usize::try_from(length).ok()?;
    // SAFETY: the caller guarantees that `length` bytes follow the length.
    let data = unsafe { message.add(LENGTH_SIZE) };
    // SAFETY: as above, and the caller guarantees that nobody writes them during `'a`.
    Some(unsafe { std::slice::from_raw_parts(data, length) })
}
