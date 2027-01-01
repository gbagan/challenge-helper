use std::ops::{Add, Range, RangeInclusive};
use std::thread;
use std::sync::atomic::{AtomicUsize, Ordering};
use num_traits::Zero;

use crate::constants::*;

pub trait ParallelIterator: Sized + Send {
    type Item: Send;
    
    fn get(&self, index: usize) -> Option<Self::Item>;

    fn start(&self) -> usize;

    fn end(&self) -> usize;

    fn current_num_threads(&self) -> usize;

    fn map<F, A>(self, f: F) -> Map<Self, F>
    where
        F: Fn(Self::Item) -> A + Sync + Send,
        A: Send,
    {
        Map::new(self, f)
    }

    fn filter<F>(self, f: F) -> Filter<Self, F>
    where
        F: Fn(&Self::Item) -> bool + Sync + Send,
    {
        Filter::new(self, f)
    }

    fn filter_map<F, A>(self, f: F) -> FilterMap<Self, F>
    where
        F: Fn(&Self::Item) -> Option<A> + Sync + Send,
        A: Send,
    {
        FilterMap::new(self, f)
    }

    fn for_each<F>(self, f: F)
    where F: Fn(Self::Item) + Sync + Send,
    Self: Sized + Send + Sync,
    {
        let counter = AtomicUsize::new(self.start());
        thread::scope(|scope| {
            for _ in 0..self.current_num_threads() {
                scope.spawn(|| {
                    while let i = counter.fetch_add(1, Ordering::Relaxed) && i < self.end() {
                        if let Some(res) = self.get(i) {
                            f(res);
                        }
                    }
                });
            }
        })
    }


    fn reduce<I, R>(self, id: I, r: R) -> Self::Item
    where
        I: Fn() -> Self::Item + Sync + Send,
        Self::Item: Clone,
        R: Fn(&Self::Item, &Self::Item) -> Self::Item + Sync + Send,
        Self: Sized + Send + Sync,
    {
        let mut results = vec![id(); self.current_num_threads()];
        let counter = AtomicUsize::new(self.start());
        thread::scope(|scope| {
            for res in &mut results {
                scope.spawn(|| {
                    while let i = counter.fetch_add(1, Ordering::Relaxed) && i < self.end() {
                        if let Some(x) = self.get(i) {
                            *res = r(res, &x);
                        }
                    }
                });
            }
        });
        results.iter().fold(id(), |x, y| r(&x, y))
    }

    fn sum(self) -> Self::Item
    where
        Self: Sized + Send + Sync,
        Self::Item: Add + Copy + Zero,
    {
        self.reduce(Self::Item::zero, |&x, &y| x+y)
    }

    fn min(self, default: Self::Item) -> Self::Item
    where
        Self: Sized + Send + Sync,
        Self::Item: Ord + Copy + Sync,
    {
        self.reduce(|| default, |&x, &y| x.min(y))
    }

    fn max(self, default: Self::Item) -> Self::Item
    where
        Self: Sized + Send + Sync,
        Self::Item: Ord + Copy + Sync,
    {
        self.reduce(|| default, |&x, &y| x.max(y))
    }
}


pub trait IntoParallelIterator {
    type Iter: ParallelIterator<Item = Self::Item>;
    type Item: Send;

    fn par_iter(self) -> Self::Iter;
}


// slice

pub struct SliceIter<'a, T: Sync> {
    slice: &'a [T],
    num_threads: usize,
}

impl<'a, T: Send + Sync + 'a> IntoParallelIterator for &'a [T] {
    type Item = &'a T;
    type Iter = SliceIter<'a, T>;

    fn par_iter(self) -> Self::Iter {
        SliceIter { slice: self, num_threads: THREADS }
    }
}

impl<'a, T: Send + Sync> SliceIter<'a, T> { 
    pub fn num_threads(&self, n: usize) -> Self {
        Self { slice: self.slice, num_threads: n }
    }
    
    pub fn chunks(&self, k: usize) -> ChunkIter<'a, T> {
        ChunkIter { slice: self.slice, size: k, num_threads: self.num_threads  }
    }

    pub fn chunks_with_index(&self, k: usize) -> ChunkWithIndexIter<'a, T> {
        ChunkWithIndexIter { slice: self.slice, size: k, num_threads: self.num_threads  }
    }
}

impl<'a, T: Send + Sync> ParallelIterator for SliceIter<'a, T> {
    type Item = &'a T;
    
    fn get(&self, index: usize) -> Option<Self::Item> {
        Some(&self.slice[index])
    }

    fn start(&self) -> usize {
        0
    }

    fn current_num_threads(&self) -> usize {
        self.num_threads
    }

    fn end(&self) -> usize {
        self.slice.len()
    }
}

// chunks

pub struct ChunkIter<'a, T: Sync> {
    slice: &'a [T],
    size: usize,
    num_threads: usize,
}

impl<'a, T: Send + Sync> ChunkIter<'a, T>  {
    pub fn num_threads(&self, n: usize) -> Self {
        Self { slice: self.slice, size: self.size, num_threads: n }
    }
}

impl<'a, T: Send + Sync> ParallelIterator for ChunkIter<'a, T>
where
{
    type Item = &'a [T];
    
    fn get(&self, index: usize) -> Option<Self::Item> {
        let start = self.size * index;
        let end = (self.size * (index + 1)).min(self.slice.len());
        Some(&self.slice[start..end])
    }

    fn start(&self) -> usize {
        0
    }

    fn end(&self) -> usize {
        self.slice.len().div_ceil(self.size)
    }

    fn current_num_threads(&self) -> usize {
        self.num_threads
    }
}

pub struct ChunkWithIndexIter<'a, T: Sync> {
    slice: &'a [T],
    size: usize,
    num_threads: usize,
}

impl<'a, T: Send + Sync> ChunkWithIndexIter<'a, T>  {
    pub fn num_threads(&self, n: usize) -> Self {
        Self { slice: self.slice, size: self.size, num_threads: n }
    }
}

impl<'a, T: Send + Sync> ParallelIterator for ChunkWithIndexIter<'a, T>
where
{
    type Item = (usize, &'a [T]);
    
    fn get(&self, index: usize) -> Option<Self::Item> {
        let start = self.size * index;
        let end = (self.size * (index + 1)).min(self.slice.len());
        Some((start, &self.slice[start..end]))
    }

    fn start(&self) -> usize {
        0
    }

    fn end(&self) -> usize {
        self.slice.len().div_ceil(self.size)
    }

    fn current_num_threads(&self) -> usize {
        self.num_threads
    }
}


// vec

impl<'a, T: Send + Sync + 'a> IntoParallelIterator for &'a Vec<T> {
    type Item = &'a T;
    type Iter = SliceIter<'a, T>;

    fn par_iter(self) -> Self::Iter {
        <&[T]>::par_iter(self)
    }
}

// ranges

pub struct RangeIter<T: Sync> {
    range: Range<T>,
    num_threads: usize,
}

impl<T: Sync + Clone> RangeIter<T>  {
    pub fn num_threads(&self, n: usize) -> Self {
        Self { range: self.range.clone(), num_threads: n }
    }
}

impl IntoParallelIterator for Range<usize> {
    type Item = usize;
    type Iter = RangeIter<usize>;

    fn par_iter(self) -> Self::Iter {
        RangeIter { range: self, num_threads: THREADS }
    }
}

impl ParallelIterator for RangeIter<usize>
where
{
    type Item = usize;
    
    fn get(&self, index: usize) -> Option<Self::Item> {
        Some(index)
    }

    fn start(&self) -> usize {
        self.range.start
    }

    fn end(&self) -> usize {
        self.range.end
    }

    fn current_num_threads(&self) -> usize {
        self.num_threads
    }
}

// inclusive ranges

pub struct RangeInclusiveIter<T: Sync> {
    range: RangeInclusive<T>,
    num_threads: usize,
}

impl<T: Sync + Clone> RangeInclusiveIter<T>  {
    pub fn num_threads(&self, n: usize) -> Self {
        Self { range: self.range.clone(), num_threads: n }
    }
}

impl IntoParallelIterator for RangeInclusive<usize> {
    type Item = usize;
    type Iter = RangeInclusiveIter<usize>;

    fn par_iter(self) -> Self::Iter {
        RangeInclusiveIter { range: self, num_threads: THREADS }
    }
}

impl ParallelIterator for RangeInclusiveIter<usize>
where
{
    type Item = usize;
    
    fn get(&self, index: usize) -> Option<Self::Item> {
        Some(index)
    }

    fn start(&self) -> usize {
        *self.range.start()
    }

    fn end(&self) -> usize {
        self.range.end() + 1
    }

    fn current_num_threads(&self) -> usize {
        self.num_threads
    }
}

// map

pub struct Map<I: ParallelIterator, F> {
    base: I,
    f: F,
} 

impl<I, F> Map<I, F>
where
    I: ParallelIterator,
{
    fn new(base: I, f: F) -> Self {
        Self { base, f }
    }
}

impl<I, F, A> ParallelIterator for Map<I, F>
where
    I: ParallelIterator,
    F: Fn(I::Item) -> A + Sync + Send,
    A: Send,
{
    type Item = A;
    
    fn get(&self, index: usize) -> Option<Self::Item> {
        self.base.get(index).map(&self.f)
    }

    fn start(&self) -> usize {
        self.base.start()
    }

    fn end(&self) -> usize {
        self.base.end()
    }

    fn current_num_threads(&self) -> usize {
        self.base.current_num_threads()
    }
}

// filter

pub struct Filter<I: ParallelIterator, F> {
    base: I,
    f: F,
} 

impl<I, F> Filter<I, F>
where
    I: ParallelIterator,
{
    fn new(base: I, f: F) -> Self {
        Self { base, f }
    }
}

impl<I, F> ParallelIterator for Filter<I, F>
where
    I: ParallelIterator,
    F: Fn(&I::Item) -> bool + Sync + Send,
{
    type Item = I::Item;
    
    fn get(&self, index: usize) -> Option<Self::Item> {
        self.base.get(index).filter(|x|(self.f)(x))
    }

    fn start(&self) -> usize {
        self.base.start()
    }

    fn end(&self) -> usize {
        self.base.end()
    }

    fn current_num_threads(&self) -> usize {
        self.base.current_num_threads()
    }
}

// filter_map

pub struct FilterMap<I: ParallelIterator, F> {
    base: I,
    f: F,
} 

impl<I, F> FilterMap<I, F>
where
    I: ParallelIterator,
{
    fn new(base: I, f: F) -> Self {
        Self { base, f }
    }
}

impl<I, F, A> ParallelIterator for FilterMap<I, F>
where
    I: ParallelIterator,
    F: Fn(I::Item) -> Option<A> + Sync + Send,
    A: Send,
{
    type Item = A;
    
    fn get(&self, index: usize) -> Option<Self::Item> {
        self.base.get(index).and_then(&self.f)
    }

    fn start(&self) -> usize {
        self.base.start()
    }

    fn end(&self) -> usize {
        self.base.end()
    }

    fn current_num_threads(&self) -> usize {
        self.base.current_num_threads()
    }

}