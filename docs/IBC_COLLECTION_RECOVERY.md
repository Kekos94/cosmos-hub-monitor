# Reprise et état des collectes IBC

Le budget des transferts reste de 40 minutes au total : 20 minutes pour les
sorties et 20 minutes pour les entrées. Les confirmations disposent d'un budget
distinct de 60 minutes.

Dans chaque direction, un premier passage répartit équitablement le temps entre
les chaînes. Le temps restant est ensuite réattribué aux seules chaînes encore
incomplètes. Le même mécanisme s'applique aux confirmations par chaîne et type
d'événement. Les erreurs d'une chaîne ne bloquent pas les tentatives des autres.

Les reprises conservent les univers de comparaison, les fournisseurs attachés
aux points de reprise et les preuves déjà enregistrées. Une incohérence d'index
continue à déclencher les vérifications directes des blocs ; elle n'est jamais
convertie en absence de transfert.

À la fin du budget, si une chaîne n'a pas terminé la dernière journée UTC close,
le collecteur signale `INCOMPLETE` et retourne un échec. Le workflow conserve son
ordre : export, sauvegarde des données et publication, puis signalement final
de l'échec. Un workflow rouge peut donc contenir des progrès valides sauvegardés.

Le bilan mail précise les chaînes à compléter pour les entrées, sorties et flux
nets. Même si GitHub signale une réussite, son objet indique « Collecte
incomplète » lorsque les données de la journée ciblée ne sont pas complètes.

Une relance reprend les journées inachevées. Elle ne garantit pas de les finir
si le fournisseur reste lent ou si son index exige de nombreux contrôles bloc
par bloc. La couverture des CSV reste la référence pour évaluer la complétude.
