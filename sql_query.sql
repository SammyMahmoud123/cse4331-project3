SET ECHO ON;
SPOOL 4331-5331_Proj3Spring26_team_01.sql;

SELECT tb.primarytitle AS movie_title,
       tr.averagerating AS rating,
       tr.numvotes AS votes,
       nb.primaryname AS lead_actor
FROM imdb00.title_basics tb
JOIN imdb00.title_ratings tr
  ON tb.tconst = tr.tconst
JOIN imdb00.title_principals tp
  ON tb.tconst = tp.tconst
JOIN imdb00.name_basics nb
  ON tp.nconst = nb.nconst
WHERE tb.startyear BETWEEN '2001' AND '2010'
  AND tb.genres LIKE '%Comedy%'
  AND tb.genres LIKE '%Romance%'
  AND tr.numvotes >= 150000
  AND tp.ordering = '1'
ORDER BY tr.averagerating DESC
FETCH FIRST 5 ROWS ONLY;

SPOOL OFF;

-- EXPLAIN PLAN for analysis
EXPLAIN PLAN FOR
SELECT tb.primarytitle AS movie_title,
       tr.averagerating AS rating,
       tr.numvotes AS votes,
       nb.primaryname AS lead_actor
FROM imdb00.title_basics tb
JOIN imdb00.title_ratings tr
  ON tb.tconst = tr.tconst
JOIN imdb00.title_principals tp
  ON tb.tconst = tp.tconst
JOIN imdb00.name_basics nb
  ON tp.nconst = nb.nconst
WHERE tb.startyear BETWEEN '2001' AND '2010'
  AND tb.genres LIKE '%Comedy%'
  AND tb.genres LIKE '%Romance%'
  AND tr.numvotes >= 150000
  AND tp.ordering = '1';
