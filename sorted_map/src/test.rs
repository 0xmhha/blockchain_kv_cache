#[cfg(test)]
mod test_basic {
    use crate::SortedMap;

    #[test]
    fn test_set_get_delete() {
        let map = SortedMap::<Vec<u8>, Option<Vec<u8>>>::new();

        let prefix: &[u8] = &[12, 123];

        // set
        {
            for i in 1..100 {
                let key: &[u8] = &[10, 50, 100, i];
                let value = vec![
                    1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 1, 2, 3, 4, 5, 6,
                    7, 8, 9, 10, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10,
                ];
                let prefix_key = [prefix, key].concat();

                map.set(prefix_key, Some(value));
            }
        }

        // get
        {
            for i in 1..100 {
                let key: &[u8] = &[10, 50, 100, i];
                let prefix_key = [prefix, key].concat();

                let entry = map.get(&prefix_key).unwrap();
                assert_eq!(
                    entry.value(),
                    &Some(vec![
                        1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 1, 2, 3, 4,
                        5, 6, 7, 8, 9, 10, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 1, 2, 3, 4, 5, 6, 7, 8,
                        9, 10,
                    ])
                );
            }
        }

        // delete
        {
            for i in 1..100 {
                let key: &[u8] = &[10, 50, 100, i];
                let prefix_key = [prefix, key].concat();

                map.delete(&prefix_key);
            }
        }

        // get
        {
            for i in 1..100 {
                let key: &[u8] = &[10, 50, 100, i];
                let prefix_key = [prefix, key].concat();

                let op_entry = map.get(&prefix_key);
                assert_eq!(op_entry.is_none(), true);
            }
        }
    }

    #[test]
    fn test_clear() {
        let map = SortedMap::<Vec<u8>, Vec<u8>>::new();

        // add data
        map.set(vec![1, 2, 3], vec![10, 20, 30]);
        map.set(vec![4, 5, 6], vec![40, 50, 60]);
        assert_eq!(map.len(), 2);
        assert_eq!(map.is_empty(), false);

        // call clear
        map.clear();
        assert_eq!(map.len(), 0);
        assert_eq!(map.is_empty(), true);

        // check after clear
        assert_eq!(map.get(&vec![1, 2, 3]).is_none(), true);
    }

    #[test]
    fn test_len() {
        let map = SortedMap::<Vec<u8>, Vec<u8>>::new();

        assert_eq!(map.len(), 0);

        map.set(vec![1], vec![10]);
        assert_eq!(map.len(), 1);

        map.set(vec![2], vec![20]);
        assert_eq!(map.len(), 2);

        map.set(vec![1], vec![11]); // update same key
        assert_eq!(map.len(), 2); // length is not changed

        map.delete(&vec![1]);
        assert_eq!(map.len(), 1);
    }

    #[test]
    fn test_is_empty() {
        let map = SortedMap::<Vec<u8>, Vec<u8>>::new();

        assert_eq!(map.is_empty(), true);

        map.set(vec![1], vec![10]);
        assert_eq!(map.is_empty(), false);

        map.delete(&vec![1]);
        assert_eq!(map.is_empty(), true);
    }

    #[test]
    fn test_iter() {
        let map = SortedMap::<Vec<u8>, Vec<u8>>::new();

        map.set(vec![1], vec![10]);
        map.set(vec![2], vec![20]);
        map.set(vec![3], vec![30]);

        let mut items: Vec<_> = map
            .iter()
            .map(|e| (e.key().clone(), e.value().clone()))
            .collect();
        items.sort_by_key(|(k, _)| k.clone());

        assert_eq!(items.len(), 3);
        assert_eq!(items[0], (vec![1], vec![10]));
        assert_eq!(items[1], (vec![2], vec![20]));
        assert_eq!(items[2], (vec![3], vec![30]));
    }
}

#[cfg(test)]
mod test_range {
    use crate::SortedMap;

    const PREFIX_0X00: &[u8] = &[0];
    const PREFIX_STRING: &[u8] = &[112, 114, 101, 102, 105, 120, 95]; // "prefix_"
    const PREFIX_0XFE: &[u8] = &[254];
    const PREFIX_0XFF: &[u8] = &[255];

    fn init_map() -> SortedMap<Vec<u8>, Vec<u8>> {
        let map = SortedMap::new();
        let mut keys = Vec::new();

        // populate the keys with prefix
        keys.push(PREFIX_0X00.to_vec());
        keys.push([PREFIX_0X00, &[0][..]].concat());
        keys.push([PREFIX_0X00, &[97][..]].concat());
        keys.push([PREFIX_0X00, &[98][..]].concat());
        keys.push([PREFIX_0X00, &[99][..]].concat());
        keys.push([PREFIX_0X00, &[255][..]].concat());

        keys.push(PREFIX_STRING.to_vec());
        keys.push([PREFIX_STRING, &[0][..]].concat());
        keys.push([PREFIX_STRING, &[97][..]].concat());
        keys.push([PREFIX_STRING, &[98][..]].concat());
        keys.push([PREFIX_STRING, &[99][..]].concat());
        keys.push([PREFIX_STRING, &[255][..]].concat());

        keys.push(PREFIX_0XFE.to_vec());
        keys.push([PREFIX_0XFE, &[0][..]].concat());
        keys.push([PREFIX_0XFE, &[97][..]].concat());
        keys.push([PREFIX_0XFE, &[98][..]].concat());
        keys.push([PREFIX_0XFE, &[99][..]].concat());
        keys.push([PREFIX_0XFE, &[255][..]].concat());

        keys.push(PREFIX_0XFF.to_vec());
        keys.push([PREFIX_0XFF, &[0][..]].concat());
        keys.push([PREFIX_0XFF, &[97][..]].concat());
        keys.push([PREFIX_0XFF, &[98][..]].concat());
        keys.push([PREFIX_0XFF, &[99][..]].concat());
        keys.push([PREFIX_0XFF, &[255][..]].concat());

        for key in &keys {
            map.set(key.clone(), key.clone());
        }

        map
    }

    #[test]
    fn test_begin_with_asc() {
        let map = init_map();
        let ret = map.range_begin_with(PREFIX_0X00, Some(&[97]), None, true, None);
        let expected = vec![vec![0, 97], vec![0, 98], vec![0, 99], vec![0, 255]];
        let keys: Vec<_> = ret.into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, expected);
    }

    #[test]
    fn test_begin_with_desc() {
        let map = init_map();
        let ret = map.range_begin_with(PREFIX_0X00, Some(&[97]), None, false, None);
        let expected = vec![vec![0, 255], vec![0, 99], vec![0, 98], vec![0, 97]];
        let keys: Vec<_> = ret.into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, expected);
    }

    #[test]
    fn test_begin_with_limit() {
        let map = init_map();
        let ret = map.range_begin_with(PREFIX_0X00, Some(&[97]), None, true, Some(2));
        assert_eq!(ret.len(), 2);
        let expected = vec![vec![0, 97], vec![0, 98]];
        let keys: Vec<_> = ret.into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, expected);
    }

    #[test]
    fn test_between_asc() {
        let map = init_map();
        let ret = map.range_between(PREFIX_0X00, None, None, None, true, None);
        let expected = vec![
            vec![0],
            vec![0, 0],
            vec![0, 97],
            vec![0, 98],
            vec![0, 99],
            vec![0, 255],
        ];
        let keys: Vec<_> = ret.into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, expected);
    }

    #[test]
    fn test_between_asc_next() {
        let map = init_map();
        let ret = map.range_between(
            PREFIX_0X00,
            Some(&[0]),
            Some(&[99]),
            Some(&[97]),
            true,
            None,
        );
        let expected = vec![vec![0, 97], vec![0, 98], vec![0, 99]];
        let keys: Vec<_> = ret.into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, expected);
    }

    #[test]
    fn test_between_desc() {
        let map = init_map();
        let ret = map.range_between(PREFIX_0X00, None, None, None, false, None);
        let expected = vec![
            vec![0, 255],
            vec![0, 99],
            vec![0, 98],
            vec![0, 97],
            vec![0, 0],
            vec![0],
        ];
        let keys: Vec<_> = ret.into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, expected);
    }

    #[test]
    fn test_between_limit() {
        let map = init_map();
        let ret = map.range_between(PREFIX_0X00, None, None, None, true, Some(3));
        assert_eq!(ret.len(), 3);
        let expected = vec![vec![0], vec![0, 0], vec![0, 97]];
        let keys: Vec<_> = ret.into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, expected);
    }

    #[test]
    fn test_eq() {
        let map = init_map();
        let ret = map.range_eq(PREFIX_0X00, Some(&[255]), true, None);
        let expected = vec![vec![0, 255]];
        let keys: Vec<_> = ret.into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, expected);
    }

    #[test]
    fn test_eq_limit() {
        let map = init_map();
        let ret = map.range_eq(PREFIX_0X00, Some(&[255]), true, Some(1));
        assert_eq!(ret.len(), 1);
        let expected = vec![vec![0, 255]];
        let keys: Vec<_> = ret.into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, expected);
    }

    #[test]
    fn test_not_eq_asc() {
        let map = init_map();
        let ret = map.range_ne(PREFIX_0X00, &[255], None, true, None);
        let expected = vec![vec![0], vec![0, 0], vec![0, 97], vec![0, 98], vec![0, 99]];
        let keys: Vec<_> = ret.into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, expected);
    }

    #[test]
    fn test_not_eq_desc() {
        let map = init_map();
        let ret = map.range_ne(PREFIX_0X00, &[255], None, false, None);
        let expected = vec![vec![0, 99], vec![0, 98], vec![0, 97], vec![0, 0], vec![0]];
        let keys: Vec<_> = ret.into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, expected);
    }

    #[test]
    fn test_not_eq_limit() {
        let map = init_map();
        let ret = map.range_ne(PREFIX_0X00, &[255], None, true, Some(2));
        assert_eq!(ret.len(), 2);
        let keys: Vec<_> = ret.into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, vec![vec![0], vec![0, 0]]);
    }

    #[test]
    fn test_le_asc() {
        let map = init_map();
        let ret = map.range_le(PREFIX_STRING, Some(&[98]), None, true, None);
        let expected = vec![
            PREFIX_STRING.to_vec(),
            [PREFIX_STRING, &[0][..]].concat(),
            [PREFIX_STRING, &[97][..]].concat(),
            [PREFIX_STRING, &[98][..]].concat(),
        ];
        let keys: Vec<_> = ret.into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, expected);
    }

    #[test]
    fn test_le_desc() {
        let map = init_map();
        let ret = map.range_le(PREFIX_STRING, Some(&[98]), None, false, None);
        let expected = vec![
            [PREFIX_STRING, &[98][..]].concat(),
            [PREFIX_STRING, &[97][..]].concat(),
            [PREFIX_STRING, &[0][..]].concat(),
            PREFIX_STRING.to_vec(),
        ];
        let keys: Vec<_> = ret.into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, expected);
    }

    #[test]
    fn test_le_limit() {
        let map = init_map();
        let ret = map.range_le(PREFIX_STRING, Some(&[98]), None, true, Some(2));
        assert_eq!(ret.len(), 2);
        let expected = vec![PREFIX_STRING.to_vec(), [PREFIX_STRING, &[0][..]].concat()];
        let keys: Vec<_> = ret.into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, expected);
    }

    #[test]
    fn test_lt_asc() {
        let map = init_map();
        let ret = map.range_lt(PREFIX_0XFE, Some(&[98]), None, true, None);
        let expected = vec![vec![254], vec![254, 0], vec![254, 97]];
        let keys: Vec<_> = ret.into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, expected);
    }

    #[test]
    fn test_lt_desc() {
        let map = init_map();
        let ret = map.range_lt(PREFIX_0XFE, Some(&[98]), None, false, None);
        let expected = vec![vec![254, 97], vec![254, 0], vec![254]];
        let keys: Vec<_> = ret.into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, expected);
    }

    #[test]
    fn test_lt_limit() {
        let map = init_map();
        let ret = map.range_lt(PREFIX_0XFE, Some(&[98]), None, true, Some(2));
        assert_eq!(ret.len(), 2);
        let expected = vec![vec![254], vec![254, 0]];
        let keys: Vec<_> = ret.into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, expected);
    }

    #[test]
    fn test_ge_asc() {
        let map = init_map();
        let ret = map.range_ge(PREFIX_0XFE, Some(&[98]), None, true, None);
        let expected = vec![vec![254, 98], vec![254, 99], vec![254, 255]];
        let keys: Vec<_> = ret.into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, expected);
    }

    #[test]
    fn test_ge_asc_next() {
        let map = init_map();
        let ret = map.range_ge(PREFIX_0XFE, Some(&[98]), Some(&[99]), true, None);
        let expected = vec![vec![254, 99], vec![254, 255]];
        let keys: Vec<_> = ret.into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, expected);
    }

    #[test]
    fn test_ge_desc() {
        let map = init_map();
        let ret = map.range_ge(PREFIX_0XFE, Some(&[98]), None, false, None);
        let expected = vec![vec![254, 255], vec![254, 99], vec![254, 98]];
        let keys: Vec<_> = ret.into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, expected);
    }

    #[test]
    fn test_ge_limit() {
        let map = init_map();
        let ret = map.range_ge(PREFIX_0XFE, Some(&[98]), None, true, Some(2));
        assert_eq!(ret.len(), 2);
        let expected = vec![vec![254, 98], vec![254, 99]];
        let keys: Vec<_> = ret.into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, expected);
    }

    #[test]
    fn test_gt_asc() {
        let map = init_map();
        let ret = map.range_gt(PREFIX_0X00, Some(&[98]), None, true, None);
        let expected = vec![vec![0, 99], vec![0, 255]];
        let keys: Vec<_> = ret.into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, expected);
    }

    #[test]
    fn test_gt_asc_next() {
        let map = init_map();
        let ret = map.range_gt(PREFIX_0X00, Some(&[97]), Some(&[98]), true, None);
        let expected = vec![vec![0, 99], vec![0, 255]];
        let keys: Vec<_> = ret.into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, expected);
    }

    #[test]
    fn test_gt_desc() {
        let map = init_map();
        let ret = map.range_gt(PREFIX_0X00, Some(&[98]), None, false, None);
        let expected = vec![vec![0, 255], vec![0, 99]];
        let keys: Vec<_> = ret.into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, expected);
    }

    #[test]
    fn test_gt_limit() {
        let map = init_map();
        let ret = map.range_gt(PREFIX_0X00, Some(&[98]), None, true, Some(1));
        assert_eq!(ret.len(), 1);
        let expected = vec![vec![0, 99]];
        let keys: Vec<_> = ret.into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, expected);
    }
}
