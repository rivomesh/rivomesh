import unittest

from check import SDD, baseline, check_matrix, check_roles, owners, read


class ProductionInventoryTest(unittest.TestCase):
    def setUp(self):
        self.roles = baseline()
        self.key = ('MYSQL', 'SOURCE')
        route = self.roles[self.key][0]
        self.loaded = dict(routeId=route['route'], capabilities=route['modes'], operations=route['operations'],
                           requirements=route['requires'], mechanism=route['mechanism'], handoff=route['handoff'])
        self.row = dict(id='MYSQL', role='SOURCE', profiles=[self.loaded])

    def test_role_and_route_drift(self):
        expected = {self.key: self.roles[self.key]}
        check_roles([self.row], expected)
        for rows in ([], [self.row, self.row], [self.row, dict(self.row, role='SINK')],
                     [dict(self.row, profiles=[])], [dict(self.row, profiles=[self.loaded] * 2)]):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                check_roles(rows, expected)
        for key, value in [('routeId', 'OTHER'), ('requirements', ['OTHER']), ('operations', []),
                           ('capabilities', []), ('mechanism', 'OTHER'), ('handoff', 'OTHER')]:
            with self.subTest(field=key), self.assertRaises(ValueError):
                check_roles([dict(self.row, profiles=[dict(self.loaded, **{key: value})])], expected)

    def test_coverage_cannot_omit_or_double_assign_an_extension(self):
        spec = read(SDD / '027-production-fidelity/requirements.json')
        owners(spec, self.roles)
        spec['coverage']['PF-32'].remove('CSV')
        with self.assertRaises(ValueError):
            owners(spec, self.roles)
        spec['coverage']['PF-32'].extend(['CSV', 'CSV'])
        with self.assertRaises(ValueError):
            owners(spec, self.roles)

    def test_unprofiled_sink_and_incomplete_mode(self):
        roles = {self.key: [self.loaded], ('RIVOMESH_HTTP_RECEIPT','SINK'): []}
        pair = 'MYSQL/RIVOMESH_HTTP_RECEIPT'
        modes = dict.fromkeys(('changes', 'snapshot', 'combined'), 'NO_STATIC_REJECTION')
        self.assertEqual({'UNPROFILED_TARGET': 1}, check_matrix({pair: modes}, roles))
        del modes['combined']
        for matrix in ({}, {pair: modes}):
            with self.assertRaises(ValueError):
                check_matrix(matrix, roles)
