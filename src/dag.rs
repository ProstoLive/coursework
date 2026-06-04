//! Ориентированный ациклический граф

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use crate::change::{Change, ChangeWithId};
use crate::cid::{Cid, compute_cid};
use crate::state::State;

/// Структура ошибки с инвариантами DAG.
/// 
/// При корректной работе возможно возникновение только [`DagError::DuplicateChange`], остальные ошибки
/// требуются для отладки.
#[derive(Debug)]
pub enum DagError {
    /// Запись с этим [`Cid`] уже существует в DAG
    DuplicateChange,

    /// Один из родителей, заявленных в [`Change::prev_ids`](prev_ids) записи отсутствует в DAG;
    MissingParent(Cid),
    
    /// Произошла подмена данных, [`Cid`] не совпадает с пересчитанным хэшем содержимого записи;
    InvalidCid,

    /// В результате топологической сортировки остались необработанные узлы (т.е. в графе существует цикл).
    CycleDetected,
}

/// Ориентированный ациклический граф (Directed Acyclic graph)
pub struct Dag {
    
    /// Хранилище всех записей и их [`Cid`]-ов.
    nodes: HashMap<Cid, Change>,

    /// Обратный индекс: родитель → множество прямых (ближайших) детей.
    /// 
    /// Нужен для O(1)-обновления [`Dag::heads`](heads) и для алгоритма Кана.
    children: HashMap<Cid, HashSet<Cid>>,

    /// Узлы без потомков --- текущие «вершины» графа.
    heads: HashSet<Cid>,
}

impl Dag {
    pub fn new() -> Self {
        Dag {
            nodes: HashMap::new(),
            children: HashMap::new(),
            heads: HashSet::new(),
        }
    }

    pub fn heads(&self) -> &HashSet<Cid> {
        &self.heads
    }
    
    /// Функция добавления записи в DAG.
    ///
    /// Удовлетворяет 3 инвариантам DAG:
    /// 1. Целостность. [`Cid`] совпадает с хэшем содержимого,
    /// 2. Дублирование. Добавляемый [`Cid`] уникален в графе,
    /// 3. Топологический порядок. Все [`Change::prev_ids`](prev_ids) уже существуют в графе
    pub fn add(&mut self, cwi: ChangeWithId) -> Result<(), DagError> {
        // Целостность
        let expected = compute_cid(
            &cwi.change.prev_ids,
            &cwi.change.payload,
            &cwi.change.author,
        );
        if expected != cwi.id {
            return Err(DagError::InvalidCid);
        }

        // Дублирование
        if self.nodes.contains_key(&cwi.id) {
            return Err(DagError::DuplicateChange);
        }

        // Топологический порядок
        for prev in &cwi.change.prev_ids {
            if !self.nodes.contains_key(prev) {
                return Err(DagError::MissingParent(*prev));
            }
        }

        let id = cwi.id;

        // Предыдущие записи удаляются из списка heads, т.к. они более не вершины.
        // Ребёнком каждой предыдущей записи записываем текущую запись
        for prev in &cwi.change.prev_ids {
            self.heads.remove(prev);
            self.children.entry(*prev).or_default().insert(id);
        }

        // В списке вершин оказывается текущая запись
        // Она же добавляется в список узлов графа.
        self.heads.insert(id);
        self.nodes.insert(id, cwi.change);

        Ok(())
    }

    /// Топологическая сортировка алгоритмом Кана.
    ///
    /// <https://www.hellointerview.com/learn/code/graphs/topological-sort>
    ///
    /// Топологической сортировкой называется линейное упорядочивание вершин ориентированного графа
    /// таким образом, что для каждой пары вершин (u, v) с дугой из u в v, вершина u предшествует
    /// вершине v.
    ///
    /// При подсчете узлов графа с нулевым количеством предшественников используется [`BTreeSet`].
    /// Эта структура данных хранит элементы в отсортированном по [`Cid`] порядке. Таким образом,
    /// если имеется несколько узлов графа с нулевым количеством предшественников, то они
    /// будут отсортированы по значению хэша единственным образом, гарантируя детерминированность
    /// топологической сортировки.
    /// Возвращает [`DagError::CycleDetected`] если после обхода остались необработанные узлы —
    /// единственно возможная причина при корректно построенном графе.
    pub fn topo_sort(&self) -> Result<Vec<ChangeWithId>, DagError> {

        // in_degree[x] = степень вхождения узла x (число родителей присутствующих в DAG).
        // Создаём хешмап из записей в DAG. Каждой записи по умолчанию ставим степень вхождения = 0
        let mut in_degree: HashMap<Cid, usize> =
            self.nodes.keys().map(|id| (*id, 0)).collect();

        // Заполняем хешмапу, считая степени вхождения
        for (id, change) in &self.nodes {
            for prev in &change.prev_ids {
                if self.nodes.contains_key(prev) {
                    *in_degree.get_mut(id).unwrap() += 1;
                }
            }
        }

        // Подсчёт узлов с in_degree = 0
        let mut queue: BTreeSet<Cid> = in_degree
            .iter()
            .filter(|&(_, &deg)| deg == 0)
            .map(|(id, _)| *id)
            .collect();

        // Результирующий порядок
        let mut result = Vec::with_capacity(self.nodes.len());
        
        // Алгоритм топологической сортировки по Кану:
        // Пока очередь (BTreeSet) не пуста:
        //     1. Извлекаем из очереди узел
        //     2. Добавляем его в результирующий порядок
        //     3. Декрементируем степень вхождения у соседних с ним узлов. Если после этого степень
        //        вхождения окажется = 0, добавляем узел в очередь.
        while let Some(&id) = queue.iter().next() {
            queue.remove(&id);
            let change = self.nodes[&id].clone();
            result.push(ChangeWithId { id, change });

            if let Some(children) = self.children.get(&id) {
                for &child in children {
                    let deg = in_degree.get_mut(&child).unwrap();
                    *deg -= 1;
                    if *deg == 0 {
                        queue.insert(child);
                    }
                }
            }
        }

        // Если обработаны не все узлы, то в графе присутствует цикл (инвариант DAG нарушен).
        if result.len() != self.nodes.len() {
            return Err(DagError::CycleDetected);
        }

        Ok(result)
    }

    /// Функция сравнения двух DAG-ов, возвращающая отсутствующие у сравниваемого DAG-а (peer-а) узлы.
    ///
    /// Функция [`Dag::add()`] не позволяет добавить узел раньше его родителей. Следовательно, все
    /// узлы DAG, находящиеся в heads, гарантированно имеют все узлы на пути от корня к heads. 
    ///
    /// Сначала найдём совпадающие узлы. Для этого выполним BFS по DAG, начиная от вершин
    /// сравниваемого графа, которые есть в текущем.Недостающие вершины --- это вершины, которые не
    /// были найдены в результате BFS. Возвращаются из функции в топологическом порядке.
    pub fn missing(&self, their_heads: &HashSet<Cid>) -> Result<Vec<ChangeWithId>, DagError> {
        
        // Hashset для узлов, которые есть в сравниваемом DAG
        let mut they_have: HashSet<Cid> = HashSet::new();

        // BFS по their_heads
        let mut queue: VecDeque<Cid> = their_heads
            .iter()
            .filter(|id| self.nodes.contains_key(id))
            .copied()
            .collect();

        while let Some(id) = queue.pop_front() {
            if they_have.insert(id) {
                if let Some(change) = self.nodes.get(&id) {
                    for prev in &change.prev_ids {
                        if !they_have.contains(prev) && self.nodes.contains_key(prev) {
                            queue.push_back(*prev);
                        }
                    }
                }
            }
        }
        
        // Возврат незатронутых узлов в топологическом порядке
        Ok(self
            .topo_sort()?
            .into_iter()
            .filter(|cwi| !they_have.contains(&cwi.id))
            .collect())
    }

    /// Последовательно применяет изменения в топологическом порядке и возвращает актуальный
    /// [`State`]
    pub fn materialize(&self) -> Result<State, DagError> {
        let sorted = self.topo_sort()?;
        let mut state = State::new();
        state.apply(&sorted);
        Ok(state)
    }
}
