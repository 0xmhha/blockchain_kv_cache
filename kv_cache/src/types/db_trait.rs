pub trait DataBase: Sized {
    type Action<'a>: WriteAction + 'a
    where
        Self: 'a;
    type Transaction<'a>: Transaction + 'a
    where
        Self: 'a;

    fn open(open_config: &[u8]) -> Result<Self, String>;
    fn tx_begin<'a>(&'a self) -> Result<Self::Transaction<'a>, String>;
}

pub trait ReadAction {
    fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, String>;

    fn range_begin_with(
        &mut self,
        prefix: &[u8],
        start_key: Option<&[u8]>,
        next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String>;

    fn range_between(
        &mut self,
        prefix: &[u8],
        start_key: Option<&[u8]>,
        end_key: Option<&[u8]>,
        next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String>;

    fn range_eq(
        &mut self,
        prefix: &[u8],
        key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String>;

    fn range_ne(
        &mut self,
        prefix: &[u8],
        comp_target: &[u8],
        next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String>;

    fn range_le(
        &mut self,
        prefix: &[u8],
        end_key: Option<&[u8]>,
        next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String>;

    fn range_lt(
        &mut self,
        prefix: &[u8],
        end_key: Option<&[u8]>,
        next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String>;

    fn range_ge(
        &mut self,
        prefix: &[u8],
        start_key: Option<&[u8]>,
        next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String>;

    fn range_gt(
        &mut self,
        prefix: &[u8],
        start_key: Option<&[u8]>,
        next_key: Option<&[u8]>,
        is_asc: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String>;
}

pub trait WriteAction: ReadAction {
    fn put(&mut self, key: &[u8], val: &[u8]) -> Result<(), String>;
    fn delete(&mut self, key: &[u8]) -> Result<(), String>;
}

pub trait Transaction: WriteAction {
    fn commit(self) -> Result<(), String>;
    fn rollback(self) -> Result<(), String>;
}
